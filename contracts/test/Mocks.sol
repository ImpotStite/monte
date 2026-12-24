// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

import {MonteClmmExecutor, IUniswapV3Pool, IPoolManager} from "../MonteClmmExecutor.sol";
import {checkedAmount} from "./TestBase.sol";

contract MockERC20 {
    string public symbol;
    uint8 public immutable decimals;
    mapping(address => uint256) public balanceOf;
    uint256 public totalSupply;

    constructor(string memory _symbol, uint8 _decimals) {
        symbol = _symbol;
        decimals = _decimals;
    }

    function mint(address to, uint256 amount) external {
        balanceOf[to] += amount;
        totalSupply += amount;
    }

    function transfer(address to, uint256 amount) external returns (bool) {
        require(balanceOf[msg.sender] >= amount, "INSUFFICIENT_BALANCE");
        balanceOf[msg.sender] -= amount;
        balanceOf[to] += amount;
        return true;
    }
}

/// USDT-style token whose `transfer` returns empty data on success.
contract MockNoReturnERC20 {
    mapping(address => uint256) public balanceOf;
    uint256 public totalSupply;

    function mint(address to, uint256 amount) external {
        balanceOf[to] += amount;
        totalSupply += amount;
    }

    function transfer(address to, uint256 amount) external {
        require(balanceOf[msg.sender] >= amount, "INSUFFICIENT_BALANCE");
        balanceOf[msg.sender] -= amount;
        balanceOf[to] += amount;
    }
}

contract MockFalseReturnERC20 {
    mapping(address => uint256) public balanceOf;

    function mint(address to, uint256 amount) external {
        balanceOf[to] += amount;
    }

    function transfer(address, uint256) external pure returns (bool) {
        return false;
    }
}

contract MockRevertingERC20 {
    function transfer(address, uint256) external pure returns (bool) {
        revert("ERC20_REVERT");
    }
}

contract MockRejectNative {
    receive() external payable {
        revert("NO_NATIVE");
    }
}

contract MockReenteringReceiver {
    MonteClmmExecutor public immutable executor;
    bool public attempted;
    bool public reenterSucceeded;

    constructor(MonteClmmExecutor _executor) {
        executor = _executor;
    }

    receive() external payable {
        if (!attempted) {
            attempted = true;
            (bool ok,) = address(executor).call(
                abi.encodeCall(MonteClmmExecutor.withdraw, (address(0), 1, address(this)))
            );
            reenterSucceeded = ok;
        }
    }
}

contract MockV3Pool is IUniswapV3Pool {
    address public immutable override token0;
    address public immutable override token1;

    uint160 public sqrtPriceX96;
    int24 public currentTick;

    struct Position {
        uint128 liquidity;
        uint256 amount0;
        uint256 amount1;
        uint128 fee0;
        uint128 fee1;
    }

    mapping(bytes32 => Position) public positions;

    bool public useCustomSwap;
    int256 public customPoolDelta0;
    int256 public customPoolDelta1;
    int24 public customPostSwapTick;
    uint160 public customPostSwapSqrt;

    bool public clampCollectToCap;
    uint128 public collectCap0;
    uint128 public collectCap1;

    bool public revertOnBurn;

    mapping(bytes32 => uint256) private _owed0;
    mapping(bytes32 => uint256) private _owed1;

    event Swap(
        address indexed sender,
        address indexed recipient,
        int256 amount0,
        int256 amount1,
        uint160 sqrtPriceX96,
        uint128 liquidity,
        int24 tick
    );

    constructor(address _token0, address _token1, uint160 _sqrtPriceX96, int24 _tick) {
        token0 = _token0;
        token1 = _token1;
        sqrtPriceX96 = _sqrtPriceX96;
        currentTick = _tick;
    }

    function setSlot0(uint160 _sqrtPriceX96, int24 _tick) external {
        sqrtPriceX96 = _sqrtPriceX96;
        currentTick = _tick;
    }

    function setCustomSwap(int256 d0, int256 d1, uint160 postSqrt, int24 postTick) external {
        useCustomSwap = true;
        customPoolDelta0 = d0;
        customPoolDelta1 = d1;
        customPostSwapSqrt = postSqrt;
        customPostSwapTick = postTick;
    }

    function clearCustomSwap() external {
        useCustomSwap = false;
    }

    function setCollectCap(uint128 cap0, uint128 cap1) external {
        clampCollectToCap = true;
        collectCap0 = cap0;
        collectCap1 = cap1;
    }

    function clearCollectCap() external {
        clampCollectToCap = false;
    }

    function setRevertOnBurn(bool enabled) external {
        revertOnBurn = enabled;
    }

    function setPositionFees(address owner_, int24 tickLower, int24 tickUpper, uint128 f0, uint128 f1)
        external
    {
        bytes32 k = keccak256(abi.encodePacked(owner_, tickLower, tickUpper));
        positions[k].fee0 = f0;
        positions[k].fee1 = f1;
    }

    function slot0()
        external
        view
        override
        returns (uint160, int24, uint16, uint16, uint16, uint8, bool)
    {
        return (sqrtPriceX96, currentTick, 0, 1, 1, 0, true);
    }

    function swap(
        address recipient,
        bool zeroForOne,
        int256 amountSpecified,
        uint160,
        bytes calldata data
    ) external override returns (int256 amount0, int256 amount1) {
        if (useCustomSwap) {
            amount0 = customPoolDelta0;
            amount1 = customPoolDelta1;
            sqrtPriceX96 = customPostSwapSqrt;
            currentTick = customPostSwapTick;
        } else {
            uint256 absAmt = amountSpecified >= 0 ? uint256(amountSpecified) : uint256(-amountSpecified);
            if (zeroForOne) {
                amount0 = int256(absAmt);
                amount1 = -int256(absAmt);
                currentTick -= 10;
            } else {
                amount0 = -int256(absAmt);
                amount1 = int256(absAmt);
                currentTick += 10;
            }
        }

        if (amount0 < 0) _transferOut(token0, recipient, uint256(-amount0));
        if (amount1 < 0) _transferOut(token1, recipient, uint256(-amount1));

        uint256 bal0Before = _balanceOf(token0);
        uint256 bal1Before = _balanceOf(token1);

        MonteClmmExecutor(payable(msg.sender)).uniswapV3SwapCallback(amount0, amount1, data);

        if (amount0 > 0) require(_balanceOf(token0) >= bal0Before + uint256(amount0), "V3_SWAP_UNPAID_0");
        if (amount1 > 0) require(_balanceOf(token1) >= bal1Before + uint256(amount1), "V3_SWAP_UNPAID_1");

        emit Swap(msg.sender, recipient, amount0, amount1, sqrtPriceX96, 1, currentTick);
    }

    function mint(
        address recipient,
        int24 tickLower,
        int24 tickUpper,
        uint128 amount,
        bytes calldata data
    ) external override returns (uint256 amount0, uint256 amount1) {
        require(tickLower < tickUpper && amount > 0, "BAD_MINT");
        if (currentTick < tickLower) {
            amount0 = uint256(amount);
            amount1 = 0;
        } else if (currentTick >= tickUpper) {
            amount0 = 0;
            amount1 = uint256(amount);
        } else {
            amount0 = uint256(amount);
            amount1 = uint256(amount);
        }

        uint256 bal0Before = _balanceOf(token0);
        uint256 bal1Before = _balanceOf(token1);

        MonteClmmExecutor(payable(msg.sender)).uniswapV3MintCallback(amount0, amount1, data);

        if (amount0 > 0) require(_balanceOf(token0) >= bal0Before + amount0, "V3_MINT_UNPAID_0");
        if (amount1 > 0) require(_balanceOf(token1) >= bal1Before + amount1, "V3_MINT_UNPAID_1");

        bytes32 k = keccak256(abi.encodePacked(recipient, tickLower, tickUpper));
        Position storage p = positions[k];
        p.liquidity += amount;
        p.amount0 += amount0;
        p.amount1 += amount1;
    }

    function burn(int24 tickLower, int24 tickUpper, uint128 amount)
        external
        override
        returns (uint256 amount0, uint256 amount1)
    {
        if (revertOnBurn) revert("BURN_CALLED");
        bytes32 k = keccak256(abi.encodePacked(msg.sender, tickLower, tickUpper));
        Position storage p = positions[k];
        require(p.liquidity >= amount, "INSUFFICIENT_LIQ");
        amount0 = p.amount0;
        amount1 = p.amount1;
        p.liquidity -= amount;
        p.amount0 = 0;
        p.amount1 = 0;
        _owed0[k] += amount0 + uint256(p.fee0);
        _owed1[k] += amount1 + uint256(p.fee1);
        p.fee0 = 0;
        p.fee1 = 0;
    }

    function collect(
        address recipient,
        int24 tickLower,
        int24 tickUpper,
        uint128 amount0Requested,
        uint128 amount1Requested
    ) external override returns (uint128 amount0, uint128 amount1) {
        bytes32 k = keccak256(abi.encodePacked(msg.sender, tickLower, tickUpper));
        uint256 o0 = _owed0[k];
        uint256 o1 = _owed1[k];
        if (clampCollectToCap) {
            if (o0 > collectCap0) o0 = collectCap0;
            if (o1 > collectCap1) o1 = collectCap1;
        }
        amount0 = o0 > amount0Requested ? amount0Requested : uint128(o0);
        amount1 = o1 > amount1Requested ? amount1Requested : uint128(o1);
        _owed0[k] -= amount0;
        _owed1[k] -= amount1;
        if (amount0 > 0) _transferOut(token0, recipient, amount0);
        if (amount1 > 0) _transferOut(token1, recipient, amount1);
    }

    function forceCallSwapCallback(address executor, int256 d0, int256 d1, bytes calldata data) external {
        MonteClmmExecutor(payable(executor)).uniswapV3SwapCallback(d0, d1, data);
    }

    function forceCallMintCallback(address executor, uint256 a0, uint256 a1, bytes calldata data) external {
        MonteClmmExecutor(payable(executor)).uniswapV3MintCallback(a0, a1, data);
    }

    function _balanceOf(address token) private view returns (uint256) {
        (bool ok, bytes memory ret) = token.staticcall(abi.encodeWithSelector(0x70a08231, address(this)));
        require(ok && ret.length >= 32, "BAL_FAIL");
        return abi.decode(ret, (uint256));
    }

    function _transferOut(address token, address to, uint256 amount) private {
        (bool ok, bytes memory ret) = token.call(abi.encodeWithSelector(0xa9059cbb, to, amount));
        require(ok && (ret.length == 0 || abi.decode(ret, (bool))), "POOL_XFER_FAIL");
    }
}

/// Uniswap v4 PoolManager mock matching StateLibrary.POOLS_SLOT == 6, Slot0 packing,
/// single-entry unlock lock, int256 flash-accounting deltas, and native MON handling.
contract MockV4PoolManager is IPoolManager {
    uint256 public constant POOLS_SLOT = 6;

    bool public unlocked;
    address public syncedCurrency;
    uint256 public syncedReserves;

    mapping(address => int256) public currencyDelta;
    address[] private _touchedCurrencies;
    mapping(address => bool) private _isTouched;

    struct V4Position {
        uint128 liquidity;
        uint128 amount0;
        uint128 amount1;
        int128 fee0;
        int128 fee1;
    }

    mapping(bytes32 => V4Position) public positions;

    bool public overrideNextModify;
    int128 public overrideModD0;
    int128 public overrideModD1;
    int128 public overrideModF0;
    int128 public overrideModF1;

    bool public overrideNextRemove;
    int128 public overrideRemD0;
    int128 public overrideRemD1;
    int128 public overrideRemF0;
    int128 public overrideRemF1;
    bool public stickyRemoveOverride;

    bool public overrideNextSwap;
    int128 public overrideSwapD0;
    int128 public overrideSwapD1;
    int24 public overrideSwapPostTick;
    uint160 public overrideSwapPostSqrt;

    bool public reenterUnlockOnSwap;
    bytes public reenterPayload;
    bool public reenterSucceeded;

    event Swap(
        bytes32 indexed id,
        address indexed sender,
        int128 amount0,
        int128 amount1,
        uint160 sqrtPriceX96,
        uint128 liquidity,
        int24 tick,
        uint24 fee
    );

    receive() external payable {}

    function poolSlot0StorageSlot(bytes32 poolHash) public pure returns (bytes32) {
        return keccak256(abi.encode(poolHash, POOLS_SLOT));
    }

    /// Pack Slot0 identically to Uniswap v4 Slot0.sol:
    /// [232..255 unused][208..231 lpFee][184..207 protocolFee][160..183 int24 tick][0..159 sqrtPriceX96].
    function packSlot0(uint160 sqrtPriceX96, int24 tick, uint24 protocolFee, uint24 lpFee)
        public
        pure
        returns (bytes32)
    {
        uint256 word = uint256(sqrtPriceX96);
        word |= uint256(uint24(tick)) << 160;
        word |= uint256(protocolFee) << 184;
        word |= uint256(lpFee) << 208;
        return bytes32(word);
    }

    function setPoolSlot0(
        bytes32 poolHash,
        uint160 sqrtPriceX96,
        int24 tick,
        uint24 protocolFee,
        uint24 lpFee
    ) external {
        bytes32 slot = poolSlot0StorageSlot(poolHash);
        bytes32 packed = packSlot0(sqrtPriceX96, tick, protocolFee, lpFee);
        assembly {
            sstore(slot, packed)
        }
    }

    function setRawSlot0(bytes32 poolHash, bytes32 rawWord) external {
        bytes32 slot = poolSlot0StorageSlot(poolHash);
        assembly {
            sstore(slot, rawWord)
        }
    }

    function extsload(bytes32 slot) external view override returns (bytes32 value) {
        assembly {
            value := sload(slot)
        }
    }

    function setPositionFees(
        bytes32 poolHash,
        address owner_,
        int24 tickLower,
        int24 tickUpper,
        bytes32 salt,
        int128 f0,
        int128 f1
    ) external {
        bytes32 pk = _posKey(poolHash, owner_, tickLower, tickUpper, salt);
        positions[pk].fee0 = f0;
        positions[pk].fee1 = f1;
    }

    function setNextModifyOverride(int128 d0, int128 d1, int128 f0, int128 f1) external {
        overrideNextModify = true;
        overrideModD0 = d0;
        overrideModD1 = d1;
        overrideModF0 = f0;
        overrideModF1 = f1;
    }

    function setNextRemoveOverride(int128 d0, int128 d1, int128 f0, int128 f1, bool sticky) external {
        overrideNextRemove = true;
        overrideRemD0 = d0;
        overrideRemD1 = d1;
        overrideRemF0 = f0;
        overrideRemF1 = f1;
        stickyRemoveOverride = sticky;
    }

    function setNextSwapOverride(int128 d0, int128 d1, uint160 postSqrt, int24 postTick) external {
        overrideNextSwap = true;
        overrideSwapD0 = d0;
        overrideSwapD1 = d1;
        overrideSwapPostSqrt = postSqrt;
        overrideSwapPostTick = postTick;
    }

    function setReenterUnlockOnSwap(bytes calldata payload) external {
        reenterUnlockOnSwap = true;
        reenterPayload = payload;
        reenterSucceeded = false;
    }

    function unlock(bytes calldata data) external override returns (bytes memory result) {
        require(!unlocked, "ALREADY_UNLOCKED");
        unlocked = true;
        result = MonteClmmExecutor(payable(msg.sender)).unlockCallback(data);
        for (uint256 i = 0; i < _touchedCurrencies.length; i++) {
            address c = _touchedCurrencies[i];
            require(currencyDelta[c] == 0, "CURRENCY_NOT_SETTLED");
            _isTouched[c] = false;
        }
        delete _touchedCurrencies;
        unlocked = false;
    }

    function swap(
        MonteClmmExecutor.PoolKey memory key,
        SwapParams memory params,
        bytes calldata
    ) external override returns (int256 delta) {
        require(unlocked, "LOCKED");
        if (reenterUnlockOnSwap) {
            reenterUnlockOnSwap = false;
            (bool ok,) = msg.sender.call(
                abi.encodeCall(MonteClmmExecutor.unlockCallback, (reenterPayload))
            );
            reenterSucceeded = ok;
        }

        bytes32 poolHash = keccak256(abi.encode(key));
        int128 d0;
        int128 d1;
        uint160 newSqrt;
        int24 newTick;
        (uint160 curSqrt, int24 curTick, uint24 pf, uint24 lf) = _readSlot0(poolHash);
        if (overrideNextSwap) {
            overrideNextSwap = false;
            d0 = overrideSwapD0;
            d1 = overrideSwapD1;
            newSqrt = overrideSwapPostSqrt;
            newTick = overrideSwapPostTick;
        } else {
            uint256 absAmt = params.amountSpecified >= 0
                ? uint256(params.amountSpecified)
                : uint256(-params.amountSpecified);
            int128 amt = int128(int256(absAmt));
            if (params.zeroForOne) {
                d0 = -amt;
                d1 = amt;
                newTick = curTick - 10;
            } else {
                d0 = amt;
                d1 = -amt;
                newTick = curTick + 10;
            }
            newSqrt = curSqrt;
        }

        bytes32 slot = poolSlot0StorageSlot(poolHash);
        bytes32 packed = packSlot0(newSqrt, newTick, pf, lf);
        assembly {
            sstore(slot, packed)
        }

        _accountDelta(key.currency0, d0);
        _accountDelta(key.currency1, d1);
        delta = _packBalanceDelta(d0, d1);
        emit Swap(poolHash, msg.sender, d0, d1, newSqrt, 1, newTick, lf);
    }

    function modifyLiquidity(
        MonteClmmExecutor.PoolKey memory key,
        ModifyLiquidityParams memory params,
        bytes calldata
    ) external override returns (int256 callerDelta, int256 feesAccrued) {
        require(unlocked, "LOCKED");
        bytes32 poolHash = keccak256(abi.encode(key));
        bytes32 pk = _posKey(poolHash, msg.sender, params.tickLower, params.tickUpper, params.salt);
        V4Position storage pos = positions[pk];

        int128 d0;
        int128 d1;
        int128 f0;
        int128 f1;

        if (params.liquidityDelta > 0) {
            uint128 liq = uint128(uint256(params.liquidityDelta));
            if (overrideNextModify) {
                overrideNextModify = false;
                d0 = overrideModD0;
                d1 = overrideModD1;
                f0 = overrideModF0;
                f1 = overrideModF1;
                pos.liquidity += liq;
                pos.amount0 = d0 < 0 ? uint128(uint256(-int256(d0))) : 0;
                pos.amount1 = d1 < 0 ? uint128(uint256(-int256(d1))) : 0;
            } else {
                (, int24 curTick,,) = _readSlot0(poolHash);
                if (curTick < params.tickLower) {
                    d0 = -int128(liq);
                    d1 = 0;
                } else if (curTick >= params.tickUpper) {
                    d0 = 0;
                    d1 = -int128(liq);
                } else {
                    d0 = -int128(liq);
                    d1 = -int128(liq);
                }
                pos.liquidity += liq;
                pos.amount0 += d0 < 0 ? uint128(-d0) : 0;
                pos.amount1 += d1 < 0 ? uint128(-d1) : 0;
            }
        } else {
            uint128 liq = uint128(uint256(-params.liquidityDelta));
            require(pos.liquidity >= liq, "V4_INSUFFICIENT_LIQ");
            pos.liquidity -= liq;
            if (overrideNextRemove) {
                if (!stickyRemoveOverride) overrideNextRemove = false;
                d0 = overrideRemD0;
                d1 = overrideRemD1;
                f0 = overrideRemF0;
                f1 = overrideRemF1;
                pos.amount0 = 0;
                pos.amount1 = 0;
                pos.fee0 = 0;
                pos.fee1 = 0;
            } else {
                f0 = pos.fee0;
                f1 = pos.fee1;
                d0 = int128(pos.amount0) + f0;
                d1 = int128(pos.amount1) + f1;
                pos.amount0 = 0;
                pos.amount1 = 0;
                pos.fee0 = 0;
                pos.fee1 = 0;
            }
        }

        _accountDelta(key.currency0, d0);
        _accountDelta(key.currency1, d1);
        callerDelta = _packBalanceDelta(d0, d1);
        feesAccrued = _packBalanceDelta(f0, f1);
    }

    // PoolManager allows sync before unlock. Native sync resets the reserve currency.
    function sync(address currency) external override {
        syncedCurrency = currency;
        if (currency != address(0)) syncedReserves = _balanceOf(currency);
    }

    function settle() external payable override returns (uint256 paid) {
        require(unlocked, "LOCKED");
        address currency = syncedCurrency;
        if (currency == address(0)) {
            paid = msg.value;
        } else {
            require(msg.value == 0, "NONZERO_NATIVE_VALUE");
            paid = _balanceOf(currency) - syncedReserves;
            syncedCurrency = address(0);
            syncedReserves = 0;
        }
        _accountDelta(currency, checkedAmount(paid));
    }

    function take(address currency, address to, uint256 amount) external override {
        require(unlocked, "LOCKED");
        _accountDelta(currency, -checkedAmount(amount));
        if (currency == address(0)) {
            (bool ok,) = to.call{value: amount}("");
            require(ok, "PM_NATIVE_TAKE_FAIL");
        } else {
            (bool ok, bytes memory ret) = currency.call(abi.encodeWithSelector(0xa9059cbb, to, amount));
            require(ok && (ret.length == 0 || abi.decode(ret, (bool))), "PM_ERC20_TAKE_FAIL");
        }
    }

    function touchedCount() external view returns (uint256) {
        return _touchedCurrencies.length;
    }

    function forceCallUnlockCallback(address executor, bytes calldata data) external returns (bytes memory) {
        return MonteClmmExecutor(payable(executor)).unlockCallback(data);
    }

    function unlockAndCall(address executor, bytes calldata data) external returns (bytes memory result) {
        require(!unlocked, "ALREADY_UNLOCKED");
        unlocked = true;
        result = MonteClmmExecutor(payable(executor)).unlockCallback(data);
        for (uint256 i = 0; i < _touchedCurrencies.length; i++) {
            address c = _touchedCurrencies[i];
            require(currencyDelta[c] == 0, "CURRENCY_NOT_SETTLED");
            _isTouched[c] = false;
        }
        delete _touchedCurrencies;
        unlocked = false;
    }

    function _readSlot0(bytes32 poolHash)
        private
        view
        returns (uint160 sqrtPriceX96, int24 tick, uint24 protocolFee, uint24 lpFee)
    {
        bytes32 slot = poolSlot0StorageSlot(poolHash);
        bytes32 word;
        assembly {
            word := sload(slot)
        }
        uint256 u = uint256(word);
        sqrtPriceX96 = uint160(u);
        assembly {
            tick := signextend(2, shr(160, word))
        }
        protocolFee = uint24(u >> 184);
        lpFee = uint24(u >> 208);
    }

    function _accountDelta(address currency, int128 delta) private {
        if (delta == 0) return;
        if (!_isTouched[currency]) {
            _isTouched[currency] = true;
            _touchedCurrencies.push(currency);
        }
        currencyDelta[currency] += delta;
    }

    function _packBalanceDelta(int128 a0, int128 a1) private pure returns (int256) {
        return (int256(a0) << 128) | int256(uint256(uint128(a1)));
    }

    function _posKey(bytes32 poolHash, address owner_, int24 tickLower, int24 tickUpper, bytes32 salt)
        private
        pure
        returns (bytes32)
    {
        return keccak256(abi.encode(poolHash, owner_, tickLower, tickUpper, salt));
    }

    function _balanceOf(address token) private view returns (uint256) {
        (bool ok, bytes memory ret) = token.staticcall(abi.encodeWithSelector(0x70a08231, address(this)));
        require(ok && ret.length >= 32, "PM_BAL_FAIL");
        return abi.decode(ret, (uint256));
    }
}
