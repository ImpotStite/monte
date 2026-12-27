// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

/// @title MonteClmmExecutor
/// @notice Thin, owner-only order-entry executor for Uniswap v3 and v4 on Monad.
///
/// Custody model (pre-funded balances):
/// - Trading inventory (native MON, WMON, ERC-20s) is held inside this contract
///   so the strategy EOA holds only gas MON. This prevents gas payments from
///   drifting spot inventory on native-MON Uniswap v4 pools.
/// - Owner deposits by transferring ERC-20s or native MON to this contract and
///   withdraws via `withdraw`.
///
/// Order semantics:
/// - IOC orders execute as single-pool swaps (`v3Swap` / `v4Swap`) capped by
///   `sqrtPriceLimitX96`. `SwapExecuted` always reports caller-perspective
///   deltas (negative = paid into pool, positive = received from pool) for both
///   v3 and v4. If the pool is already at or past the limit, where its `swap`
///   would revert, the order trades nothing and both deltas are zero.
/// - Limit orders execute as single-sided concentrated-liquidity positions
///   (`v3PlaceLimit` / `v4PlaceLimit`) keyed by a strategy-assigned `uint64 cloid`.
///   Expected market-move refusals (`PostOnlyWouldCross`, `OrderNotLive`) emit
///   `LimitRejected` without reverting so the off-chain adapter can classify
///   them cleanly from transaction receipts without opaque revert escalation.
/// - `v3ReplaceLimit` / `v4ReplaceLimit` check post-only before burning so a
///   crossing replacement emits `LimitRejected` and leaves the parent resting.
/// - `v3CancelAll` / `v4CancelAll` burn and collect every active position on
///   the target pool in one transaction.
contract MonteClmmExecutor {
    // -------------------------------------------------------------------------
    // Errors & Reject Codes
    // -------------------------------------------------------------------------

    error NotOwner();
    error InvalidCallbackCaller();
    error DuplicateOrderId();
    error DuplicateTickRange();
    error InvalidTickRange();
    error InvalidLiquidity();
    error ZeroOutputDebit();
    error TransferFailed();
    error ZeroAddress();

    uint8 public constant REJECT_POST_ONLY_WOULD_CROSS = 1;
    uint8 public constant REJECT_ORDER_NOT_LIVE = 2;

    // -------------------------------------------------------------------------
    // Events (shared shape across v3 and v4)
    // -------------------------------------------------------------------------

    /// @notice Emitted on both v3 and v4 swaps with caller-perspective deltas:
    /// negative = paid by this executor into the pool, positive = received.
    event SwapExecuted(
        bytes32 indexed poolKeyHash,
        uint64 indexed cloid,
        int256 amount0,
        int256 amount1,
        uint160 sqrtPriceX96,
        int24 tick
    );

    event LimitPlaced(
        bytes32 indexed poolKeyHash,
        uint64 indexed cloid,
        int24 tickLower,
        int24 tickUpper,
        uint128 liquidity,
        uint256 amount0,
        uint256 amount1
    );

    event LimitCanceled(
        bytes32 indexed poolKeyHash,
        uint64 indexed cloid,
        uint256 amount0,
        uint256 amount1,
        uint256 fee0,
        uint256 fee1
    );

    event LimitReplaced(
        bytes32 indexed poolKeyHash,
        uint64 indexed oldCloid,
        uint64 indexed newCloid,
        int24 newTickLower,
        int24 newTickUpper,
        uint128 newLiquidity,
        uint256 oldAmount0,
        uint256 oldAmount1,
        uint256 oldFee0,
        uint256 oldFee1,
        uint256 newAmount0,
        uint256 newAmount1
    );

    event LimitRejected(bytes32 indexed poolKeyHash, uint64 indexed cloid, uint8 reason);

    // -------------------------------------------------------------------------
    // Types
    // -------------------------------------------------------------------------

    struct PoolKey {
        address currency0;
        address currency1;
        uint24 fee;
        int24 tickSpacing;
        address hooks;
    }

    struct ActiveOrder {
        int24 tickLower;
        int24 tickUpper;
        uint128 liquidity;
        bool isBuy;
        bool live;
    }

    enum V4Action {
        Swap,
        PlaceLimit,
        CancelLimit,
        ReplaceLimit,
        CancelAll
    }

    // -------------------------------------------------------------------------
    // Immutables & State
    // -------------------------------------------------------------------------

    address public immutable owner;
    address public immutable v4PoolManager;

    /// @dev Guard for v3 callbacks: only the active pool may call back.
    address private _activeV3Pool;
    /// @dev Guard for v4 unlockCallback: only accepted during an unlock initiated here.
    bool private _inV4Unlock;

    /// @dev poolKeyHash => cloid => ActiveOrder
    mapping(bytes32 => mapping(uint64 => ActiveOrder)) private _orders;
    /// @dev poolKeyHash => list of active cloids (for startup/shutdown cancelAll)
    mapping(bytes32 => uint64[]) private _activeCloids;
    /// @dev poolKeyHash => cloid => 1-based index in `_activeCloids`
    mapping(bytes32 => mapping(uint64 => uint256)) private _cloidIndex;
    /// @dev poolKeyHash => keccak256(tickLower, tickUpper) => occupied (v3 has no salt)
    mapping(bytes32 => mapping(bytes32 => bool)) private _v3RangeOccupied;

    // -------------------------------------------------------------------------
    // Modifiers & Constructor
    // -------------------------------------------------------------------------

    modifier onlyOwner() {
        if (msg.sender != owner) revert NotOwner();
        _;
    }

    constructor(address _owner, address _v4PoolManager) {
        if (_owner == address(0)) revert ZeroAddress();
        owner = _owner;
        v4PoolManager = _v4PoolManager;
    }

    receive() external payable {}

    // -------------------------------------------------------------------------
    // Custody (Owner-only withdrawals)
    // -------------------------------------------------------------------------

    function withdraw(address token, uint256 amount, address to) external onlyOwner {
        if (to == address(0)) revert ZeroAddress();
        if (token == address(0)) {
            (bool ok,) = to.call{value: amount}("");
            if (!ok) revert TransferFailed();
        } else {
            _safeTransfer(token, to, amount);
        }
    }

    // -------------------------------------------------------------------------
    // Views (Startup & Reconciliation)
    // -------------------------------------------------------------------------

    function activeOrderIds(bytes32 poolKeyHash) external view returns (uint64[] memory) {
        return _activeCloids[poolKeyHash];
    }

    function getOrder(bytes32 poolKeyHash, uint64 cloid)
        external
        view
        returns (int24 tickLower, int24 tickUpper, uint128 liquidity, bool isBuy, bool live)
    {
        ActiveOrder storage o = _orders[poolKeyHash][cloid];
        return (o.tickLower, o.tickUpper, o.liquidity, o.isBuy, o.live);
    }

    function v3PoolKeyHash(address pool) public pure returns (bytes32) {
        return bytes32(uint256(uint160(pool)));
    }

    function v4PoolKeyHash(PoolKey memory key) public pure returns (bytes32) {
        return keccak256(abi.encode(key));
    }

    // -------------------------------------------------------------------------
    // Uniswap v3 Order Entry
    // -------------------------------------------------------------------------

    function v3Swap(
        address pool,
        bool zeroForOne,
        int256 amountSpecified,
        uint160 sqrtPriceLimitX96,
        uint64 cloid
    ) external onlyOwner returns (int256 amount0, int256 amount1) {
        bytes32 poolHash = v3PoolKeyHash(pool);
        (uint160 sqrtPriceX96, int24 tick,,,,,) = IUniswapV3Pool(pool).slot0();
        if (_limitPassed(zeroForOne, sqrtPriceX96, sqrtPriceLimitX96)) {
            emit SwapExecuted(poolHash, cloid, 0, 0, sqrtPriceX96, tick);
            return (0, 0);
        }

        _activeV3Pool = pool;
        (int256 poolDelta0, int256 poolDelta1) = IUniswapV3Pool(pool).swap(
            address(this),
            zeroForOne,
            amountSpecified,
            sqrtPriceLimitX96,
            abi.encode(pool)
        );
        _activeV3Pool = address(0);
        // Normalize pool-perspective deltas to caller-perspective (matching v4).
        amount0 = -poolDelta0;
        amount1 = -poolDelta1;
        _checkSwapOutput(amount0, amount1);
        (sqrtPriceX96, tick,,,,,) = IUniswapV3Pool(pool).slot0();
        emit SwapExecuted(poolHash, cloid, amount0, amount1, sqrtPriceX96, tick);
    }

    function v3PlaceLimit(
        address pool,
        int24 tickLower,
        int24 tickUpper,
        uint128 liquidity,
        bool isBuy,
        uint64 cloid
    ) external onlyOwner returns (uint256 amount0, uint256 amount1) {
        bytes32 poolHash = v3PoolKeyHash(pool);
        _validateNewOrder(poolHash, tickLower, tickUpper, liquidity, cloid);
        bytes32 rangeKey = _rangeKey(tickLower, tickUpper);
        if (_v3RangeOccupied[poolHash][rangeKey]) revert DuplicateTickRange();

        (, int24 currentTick,,,,,) = IUniswapV3Pool(pool).slot0();
        if (!_isPostOnly(currentTick, tickLower, tickUpper, isBuy)) {
            emit LimitRejected(poolHash, cloid, REJECT_POST_ONLY_WOULD_CROSS);
            return (0, 0);
        }

        _activeV3Pool = pool;
        (amount0, amount1) = IUniswapV3Pool(pool).mint(
            address(this),
            tickLower,
            tickUpper,
            liquidity,
            abi.encode(pool)
        );
        _activeV3Pool = address(0);

        _v3RangeOccupied[poolHash][rangeKey] = true;
        _recordOrder(poolHash, cloid, tickLower, tickUpper, liquidity, isBuy);
        emit LimitPlaced(poolHash, cloid, tickLower, tickUpper, liquidity, amount0, amount1);
    }

    function v3CancelLimit(address pool, uint64 cloid)
        external
        onlyOwner
        returns (uint256 amount0, uint256 amount1, uint256 fee0, uint256 fee1)
    {
        bytes32 poolHash = v3PoolKeyHash(pool);
        if (!_orders[poolHash][cloid].live) {
            emit LimitRejected(poolHash, cloid, REJECT_ORDER_NOT_LIVE);
            return (0, 0, 0, 0);
        }
        (amount0, amount1, fee0, fee1) = _v3BurnAndCollect(pool, poolHash, cloid);
        emit LimitCanceled(poolHash, cloid, amount0, amount1, fee0, fee1);
    }

    function v3ReplaceLimit(
        address pool,
        uint64 oldCloid,
        uint64 newCloid,
        int24 newTickLower,
        int24 newTickUpper,
        uint128 newLiquidity,
        bool isBuy
    ) external onlyOwner {
        bytes32 poolHash = v3PoolKeyHash(pool);
        ActiveOrder storage oldOrder = _orders[poolHash][oldCloid];
        if (!oldOrder.live) {
            emit LimitRejected(poolHash, newCloid, REJECT_ORDER_NOT_LIVE);
            return;
        }
        _validateNewOrder(poolHash, newTickLower, newTickUpper, newLiquidity, newCloid);
        (, int24 currentTick,,,,,) = IUniswapV3Pool(pool).slot0();
        if (!_isPostOnly(currentTick, newTickLower, newTickUpper, isBuy)) {
            emit LimitRejected(poolHash, newCloid, REJECT_POST_ONLY_WOULD_CROSS);
            return;
        }

        bytes32 oldRangeKey = _rangeKey(oldOrder.tickLower, oldOrder.tickUpper);
        bytes32 newRangeKey = _rangeKey(newTickLower, newTickUpper);
        if (newRangeKey != oldRangeKey && _v3RangeOccupied[poolHash][newRangeKey]) {
            revert DuplicateTickRange();
        }

        (uint256 oldA0, uint256 oldA1, uint256 oldF0, uint256 oldF1) =
            _v3BurnAndCollect(pool, poolHash, oldCloid);

        _activeV3Pool = pool;
        (uint256 newA0, uint256 newA1) = IUniswapV3Pool(pool).mint(
            address(this),
            newTickLower,
            newTickUpper,
            newLiquidity,
            abi.encode(pool)
        );
        _activeV3Pool = address(0);

        _v3RangeOccupied[poolHash][newRangeKey] = true;
        _recordOrder(poolHash, newCloid, newTickLower, newTickUpper, newLiquidity, isBuy);
        emit LimitReplaced(
            poolHash,
            oldCloid,
            newCloid,
            newTickLower,
            newTickUpper,
            newLiquidity,
            oldA0,
            oldA1,
            oldF0,
            oldF1,
            newA0,
            newA1
        );
    }

    function v3CancelAll(address pool) external onlyOwner {
        bytes32 poolHash = v3PoolKeyHash(pool);
        uint64[] storage list = _activeCloids[poolHash];
        while (list.length > 0) {
            uint64 cloid = list[list.length - 1];
            (uint256 a0, uint256 a1, uint256 f0, uint256 f1) =
                _v3BurnAndCollect(pool, poolHash, cloid);
            emit LimitCanceled(poolHash, cloid, a0, a1, f0, f1);
        }
    }

    function uniswapV3SwapCallback(int256 amount0Delta, int256 amount1Delta, bytes calldata data)
        external
    {
        if (msg.sender != _activeV3Pool || msg.sender == address(0)) {
            revert InvalidCallbackCaller();
        }
        address pool = abi.decode(data, (address));
        if (amount0Delta > 0) {
            _safeTransfer(IUniswapV3Pool(pool).token0(), msg.sender, uint256(amount0Delta));
        }
        if (amount1Delta > 0) {
            _safeTransfer(IUniswapV3Pool(pool).token1(), msg.sender, uint256(amount1Delta));
        }
    }

    function uniswapV3MintCallback(uint256 amount0Owed, uint256 amount1Owed, bytes calldata data)
        external
    {
        if (msg.sender != _activeV3Pool || msg.sender == address(0)) {
            revert InvalidCallbackCaller();
        }
        address pool = abi.decode(data, (address));
        if (amount0Owed > 0) {
            _safeTransfer(IUniswapV3Pool(pool).token0(), msg.sender, amount0Owed);
        }
        if (amount1Owed > 0) {
            _safeTransfer(IUniswapV3Pool(pool).token1(), msg.sender, amount1Owed);
        }
    }

    function _v3BurnAndCollect(address pool, bytes32 poolHash, uint64 cloid)
        private
        returns (uint256 amount0, uint256 amount1, uint256 fee0, uint256 fee1)
    {
        ActiveOrder memory o = _removeOrder(poolHash, cloid);
        _v3RangeOccupied[poolHash][_rangeKey(o.tickLower, o.tickUpper)] = false;
        (amount0, amount1) = IUniswapV3Pool(pool).burn(o.tickLower, o.tickUpper, o.liquidity);
        (uint128 collected0, uint128 collected1) = IUniswapV3Pool(pool).collect(
            address(this),
            o.tickLower,
            o.tickUpper,
            type(uint128).max,
            type(uint128).max
        );
        fee0 = collected0 > amount0 ? uint256(collected0) - amount0 : 0;
        fee1 = collected1 > amount1 ? uint256(collected1) - amount1 : 0;
    }

    // -------------------------------------------------------------------------
    // Uniswap v4 Order Entry (via IPoolManager.unlock)
    // -------------------------------------------------------------------------

    function v4Swap(
        PoolKey calldata key,
        bool zeroForOne,
        int256 amountSpecified,
        uint160 sqrtPriceLimitX96,
        uint64 cloid
    ) external onlyOwner {
        _v4Unlock(
            abi.encode(V4Action.Swap, key, zeroForOne, amountSpecified, sqrtPriceLimitX96, cloid)
        );
    }

    function v4PlaceLimit(
        PoolKey calldata key,
        int24 tickLower,
        int24 tickUpper,
        uint128 liquidity,
        bool isBuy,
        uint64 cloid
    ) external onlyOwner {
        _v4Unlock(
            abi.encode(V4Action.PlaceLimit, key, tickLower, tickUpper, liquidity, isBuy, cloid)
        );
    }

    function v4CancelLimit(PoolKey calldata key, uint64 cloid) external onlyOwner {
        _v4Unlock(abi.encode(V4Action.CancelLimit, key, cloid));
    }

    function v4ReplaceLimit(
        PoolKey calldata key,
        uint64 oldCloid,
        uint64 newCloid,
        int24 newTickLower,
        int24 newTickUpper,
        uint128 newLiquidity,
        bool isBuy
    ) external onlyOwner {
        _v4Unlock(
            abi.encode(
                V4Action.ReplaceLimit,
                key,
                oldCloid,
                newCloid,
                newTickLower,
                newTickUpper,
                newLiquidity,
                isBuy
            )
        );
    }

    function v4CancelAll(PoolKey calldata key) external onlyOwner {
        _v4Unlock(abi.encode(V4Action.CancelAll, key));
    }

    function _v4Unlock(bytes memory data) private {
        _inV4Unlock = true;
        IPoolManager(v4PoolManager).unlock(data);
        _inV4Unlock = false;
    }

    function unlockCallback(bytes calldata rawData) external returns (bytes memory) {
        if (msg.sender != v4PoolManager || !_inV4Unlock) revert InvalidCallbackCaller();
        _inV4Unlock = false;
        V4Action action = abi.decode(rawData, (V4Action));

        if (action == V4Action.Swap) {
            (
                ,
                PoolKey memory key,
                bool zeroForOne,
                int256 amountSpecified,
                uint160 sqrtPriceLimitX96,
                uint64 cloid
            ) = abi.decode(rawData, (V4Action, PoolKey, bool, int256, uint160, uint64));

            bytes32 poolHash = v4PoolKeyHash(key);
            (uint160 sqrtPriceX96, int24 tick) = _v4Slot0(poolHash);
            if (_limitPassed(zeroForOne, sqrtPriceX96, sqrtPriceLimitX96)) {
                emit SwapExecuted(poolHash, cloid, 0, 0, sqrtPriceX96, tick);
                return "";
            }

            int256 delta = IPoolManager(v4PoolManager).swap(
                key,
                IPoolManager.SwapParams({
                    zeroForOne: zeroForOne,
                    amountSpecified: amountSpecified,
                    sqrtPriceLimitX96: sqrtPriceLimitX96
                }),
                ""
            );
            (int128 d0, int128 d1) = _unpackBalanceDelta(delta);
            _checkSwapOutput(d0, d1);
            _settleOrTake(key.currency0, d0);
            _settleOrTake(key.currency1, d1);

            (sqrtPriceX96, tick) = _v4Slot0(poolHash);
            emit SwapExecuted(poolHash, cloid, int256(d0), int256(d1), sqrtPriceX96, tick);
        } else if (action == V4Action.PlaceLimit) {
            (
                ,
                PoolKey memory key,
                int24 tickLower,
                int24 tickUpper,
                uint128 liquidity,
                bool isBuy,
                uint64 cloid
            ) = abi.decode(rawData, (V4Action, PoolKey, int24, int24, uint128, bool, uint64));

            bytes32 poolHash = v4PoolKeyHash(key);
            _validateNewOrder(poolHash, tickLower, tickUpper, liquidity, cloid);
            (, int24 currentTick) = _v4Slot0(poolHash);
            if (!_isPostOnly(currentTick, tickLower, tickUpper, isBuy)) {
                emit LimitRejected(poolHash, cloid, REJECT_POST_ONLY_WOULD_CROSS);
                return "";
            }

            (int256 callerDelta,) = IPoolManager(v4PoolManager).modifyLiquidity(
                key,
                IPoolManager.ModifyLiquidityParams({
                    tickLower: tickLower,
                    tickUpper: tickUpper,
                    liquidityDelta: int256(uint256(liquidity)),
                    salt: bytes32(uint256(cloid))
                }),
                ""
            );
            (int128 d0, int128 d1) = _unpackBalanceDelta(callerDelta);
            _settleOrTake(key.currency0, d0);
            _settleOrTake(key.currency1, d1);

            _recordOrder(poolHash, cloid, tickLower, tickUpper, liquidity, isBuy);
            emit LimitPlaced(
                poolHash,
                cloid,
                tickLower,
                tickUpper,
                liquidity,
                d0 < 0 ? uint256(-int256(d0)) : 0,
                d1 < 0 ? uint256(-int256(d1)) : 0
            );
        } else if (action == V4Action.CancelLimit) {
            (, PoolKey memory key, uint64 cloid) = abi.decode(rawData, (V4Action, PoolKey, uint64));
            bytes32 poolHash = v4PoolKeyHash(key);
            if (!_orders[poolHash][cloid].live) {
                emit LimitRejected(poolHash, cloid, REJECT_ORDER_NOT_LIVE);
                return "";
            }
            (int128 d0, int128 d1, uint256 a0, uint256 a1, uint256 f0, uint256 f1) =
                _v4RemoveLiquidity(key, poolHash, cloid);
            _settleOrTake(key.currency0, d0);
            _settleOrTake(key.currency1, d1);
            emit LimitCanceled(poolHash, cloid, a0, a1, f0, f1);
        } else if (action == V4Action.ReplaceLimit) {
            (
                ,
                PoolKey memory key,
                uint64 oldCloid,
                uint64 newCloid,
                int24 newTickLower,
                int24 newTickUpper,
                uint128 newLiquidity,
                bool isBuy
            ) = abi.decode(
                rawData, (V4Action, PoolKey, uint64, uint64, int24, int24, uint128, bool)
            );
            bytes32 poolHash = v4PoolKeyHash(key);
            if (!_orders[poolHash][oldCloid].live) {
                emit LimitRejected(poolHash, newCloid, REJECT_ORDER_NOT_LIVE);
                return "";
            }
            _validateNewOrder(poolHash, newTickLower, newTickUpper, newLiquidity, newCloid);
            (, int24 currentTick) = _v4Slot0(poolHash);
            if (!_isPostOnly(currentTick, newTickLower, newTickUpper, isBuy)) {
                emit LimitRejected(poolHash, newCloid, REJECT_POST_ONLY_WOULD_CROSS);
                return "";
            }

            (int128 oldD0, int128 oldD1, uint256 oldA0, uint256 oldA1, uint256 oldF0, uint256 oldF1)
            = _v4RemoveLiquidity(key, poolHash, oldCloid);

            (int256 newCallerDelta,) = IPoolManager(v4PoolManager).modifyLiquidity(
                key,
                IPoolManager.ModifyLiquidityParams({
                    tickLower: newTickLower,
                    tickUpper: newTickUpper,
                    liquidityDelta: int256(uint256(newLiquidity)),
                    salt: bytes32(uint256(newCloid))
                }),
                ""
            );
            (int128 newD0, int128 newD1) = _unpackBalanceDelta(newCallerDelta);

            // Flash-accounting delta netting across burn + mint in one unlock.
            _settleOrTake(key.currency0, int256(oldD0) + int256(newD0));
            _settleOrTake(key.currency1, int256(oldD1) + int256(newD1));

            _recordOrder(poolHash, newCloid, newTickLower, newTickUpper, newLiquidity, isBuy);
            emit LimitReplaced(
                poolHash,
                oldCloid,
                newCloid,
                newTickLower,
                newTickUpper,
                newLiquidity,
                oldA0,
                oldA1,
                oldF0,
                oldF1,
                newD0 < 0 ? uint256(-int256(newD0)) : 0,
                newD1 < 0 ? uint256(-int256(newD1)) : 0
            );
        } else if (action == V4Action.CancelAll) {
            (, PoolKey memory key) = abi.decode(rawData, (V4Action, PoolKey));
            bytes32 poolHash = v4PoolKeyHash(key);
            uint64[] storage list = _activeCloids[poolHash];
            int256 net0 = 0;
            int256 net1 = 0;
            while (list.length > 0) {
                uint64 cloid = list[list.length - 1];
                (int128 d0, int128 d1, uint256 a0, uint256 a1, uint256 f0, uint256 f1) =
                    _v4RemoveLiquidity(key, poolHash, cloid);
                net0 += d0;
                net1 += d1;
                emit LimitCanceled(poolHash, cloid, a0, a1, f0, f1);
            }
            _settleOrTake(key.currency0, net0);
            _settleOrTake(key.currency1, net1);
        }

        return "";
    }

    function _v4RemoveLiquidity(PoolKey memory key, bytes32 poolHash, uint64 cloid)
        private
        returns (int128 d0, int128 d1, uint256 a0, uint256 a1, uint256 f0, uint256 f1)
    {
        ActiveOrder memory o = _removeOrder(poolHash, cloid);
        (int256 callerDelta, int256 feesAccrued) = IPoolManager(v4PoolManager).modifyLiquidity(
            key,
            IPoolManager.ModifyLiquidityParams({
                tickLower: o.tickLower,
                tickUpper: o.tickUpper,
                liquidityDelta: -int256(uint256(o.liquidity)),
                salt: bytes32(uint256(cloid))
            }),
            ""
        );
        (d0, d1) = _unpackBalanceDelta(callerDelta);
        (int128 fd0, int128 fd1) = _unpackBalanceDelta(feesAccrued);
        uint256 total0 = d0 > 0 ? uint256(uint128(d0)) : 0;
        uint256 total1 = d1 > 0 ? uint256(uint128(d1)) : 0;
        f0 = fd0 > 0 ? uint256(uint128(fd0)) : 0;
        f1 = fd1 > 0 ? uint256(uint128(fd1)) : 0;
        if (f0 > total0) f0 = total0;
        if (f1 > total1) f1 = total1;
        a0 = total0 - f0;
        a1 = total1 - f1;
    }

    function _v4Slot0(bytes32 poolHash) internal view returns (uint160 sqrtPriceX96, int24 tick) {
        // StateLibrary.POOLS_SLOT == 6
        bytes32 slot = keccak256(abi.encode(poolHash, uint256(6)));
        bytes32 word = IPoolManager(v4PoolManager).extsload(slot);
        sqrtPriceX96 = uint160(uint256(word));
        tick = int24(int256(uint256(word) >> 160));
    }

    // PoolManager nets in int256 but casts each take and payment to int128.
    uint256 private constant MAX_SETTLEMENT = uint128(type(int128).max);

    function _settleOrTake(address currency, int256 delta) private {
        IPoolManager manager = IPoolManager(v4PoolManager);
        uint256 remaining = uint256(delta < 0 ? -delta : delta);
        while (remaining > 0) {
            uint256 amount = remaining > MAX_SETTLEMENT ? MAX_SETTLEMENT : remaining;
            if (delta > 0) {
                manager.take(currency, address(this), amount);
            } else {
                // Each payment needs a fresh reserve snapshot. Native sync clears any prior token.
                manager.sync(currency);
                if (currency == address(0)) {
                    manager.settle{value: amount}();
                } else {
                    _safeTransfer(currency, v4PoolManager, amount);
                    manager.settle();
                }
            }
            remaining -= amount;
        }
    }

    function _unpackBalanceDelta(int256 delta) internal pure returns (int128 amount0, int128 amount1) {
        amount0 = int128(delta >> 128);
        amount1 = int128(delta);
    }

    // -------------------------------------------------------------------------
    // Internal Order Bookkeeping & Post-Only Guards
    // -------------------------------------------------------------------------

    function _rangeKey(int24 tickLower, int24 tickUpper) private pure returns (bytes32) {
        return keccak256(abi.encode(tickLower, tickUpper));
    }

    function _validateNewOrder(
        bytes32 poolHash,
        int24 tickLower,
        int24 tickUpper,
        uint128 liquidity,
        uint64 cloid
    ) private view {
        if (tickLower >= tickUpper) revert InvalidTickRange();
        if (liquidity == 0) revert InvalidLiquidity();
        if (_orders[poolHash][cloid].live) revert DuplicateOrderId();
    }

    /// Whether the pool is already at or past a swap's limit, where both v3 and
    /// v4 pools revert. `zeroForOne` moves the price down.
    function _limitPassed(bool zeroForOne, uint160 sqrtPriceX96, uint160 sqrtPriceLimitX96)
        private
        pure
        returns (bool)
    {
        return zeroForOne ? sqrtPriceLimitX96 >= sqrtPriceX96 : sqrtPriceLimitX96 <= sqrtPriceX96;
    }

    // Both swaps use caller-perspective deltas. Allow a true no-op, but
    // revert the transaction if input was taken without any output.
    function _checkSwapOutput(int256 d0, int256 d1) private pure {
        if ((d0 < 0 && d1 <= 0) || (d1 < 0 && d0 <= 0)) revert ZeroOutputDebit();
    }

    function _isPostOnly(int24 currentTick, int24 tickLower, int24 tickUpper, bool isBuy)
        private
        pure
        returns (bool)
    {
        // Buy limit rests 100% currency1 (quote) when tickUpper <= currentTick
        // (matching Uniswap v3/v4's `slot0.tick >= tickUpper` single-sided branch).
        // Sell limit rests 100% currency0 (base) when tickLower > currentTick.
        return isBuy ? tickUpper <= currentTick : tickLower > currentTick;
    }

    function _recordOrder(
        bytes32 poolHash,
        uint64 cloid,
        int24 tickLower,
        int24 tickUpper,
        uint128 liquidity,
        bool isBuy
    ) private {
        _orders[poolHash][cloid] = ActiveOrder({
            tickLower: tickLower,
            tickUpper: tickUpper,
            liquidity: liquidity,
            isBuy: isBuy,
            live: true
        });
        _activeCloids[poolHash].push(cloid);
        _cloidIndex[poolHash][cloid] = _activeCloids[poolHash].length;
    }

    function _removeOrder(bytes32 poolHash, uint64 cloid) private returns (ActiveOrder memory o) {
        o = _orders[poolHash][cloid];
        delete _orders[poolHash][cloid];

        uint256 idx = _cloidIndex[poolHash][cloid];
        uint64[] storage list = _activeCloids[poolHash];
        uint256 lastIdx = list.length;
        if (idx != lastIdx) {
            uint64 moved = list[lastIdx - 1];
            list[idx - 1] = moved;
            _cloidIndex[poolHash][moved] = idx;
        }
        list.pop();
        delete _cloidIndex[poolHash][cloid];
    }

    function _safeTransfer(address token, address to, uint256 amount) private {
        (bool ok, bytes memory ret) =
            token.call(abi.encodeWithSelector(0xa9059cbb, to, amount));
        if (!ok || (ret.length != 0 && !abi.decode(ret, (bool)))) {
            revert TransferFailed();
        }
    }
}

interface IUniswapV3Pool {
    function token0() external view returns (address);
    function token1() external view returns (address);
    function slot0()
        external
        view
        returns (
            uint160 sqrtPriceX96,
            int24 tick,
            uint16 observationIndex,
            uint16 observationCardinality,
            uint16 observationCardinalityNext,
            uint8 feeProtocol,
            bool unlocked
        );
    function swap(
        address recipient,
        bool zeroForOne,
        int256 amountSpecified,
        uint160 sqrtPriceLimitX96,
        bytes calldata data
    ) external returns (int256 amount0, int256 amount1);
    function mint(
        address recipient,
        int24 tickLower,
        int24 tickUpper,
        uint128 amount,
        bytes calldata data
    ) external returns (uint256 amount0, uint256 amount1);
    function burn(int24 tickLower, int24 tickUpper, uint128 amount)
        external
        returns (uint256 amount0, uint256 amount1);
    function collect(
        address recipient,
        int24 tickLower,
        int24 tickUpper,
        uint128 amount0Requested,
        uint128 amount1Requested
    ) external returns (uint128 amount0, uint128 amount1);
}

interface IPoolManager {
    struct SwapParams {
        bool zeroForOne;
        int256 amountSpecified;
        uint160 sqrtPriceLimitX96;
    }

    struct ModifyLiquidityParams {
        int24 tickLower;
        int24 tickUpper;
        int256 liquidityDelta;
        bytes32 salt;
    }

    function unlock(bytes calldata data) external returns (bytes memory);
    function swap(
        MonteClmmExecutor.PoolKey memory key,
        SwapParams memory params,
        bytes calldata hookData
    ) external returns (int256 delta);
    function modifyLiquidity(
        MonteClmmExecutor.PoolKey memory key,
        ModifyLiquidityParams memory params,
        bytes calldata hookData
    ) external returns (int256 callerDelta, int256 feesAccrued);
    function sync(address currency) external;
    function settle() external payable returns (uint256 paid);
    function take(address currency, address to, uint256 amount) external;
    function extsload(bytes32 slot) external view returns (bytes32 value);
}
