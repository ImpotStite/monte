// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

import {MonteClmmExecutor, IUniswapV3Pool, IPoolManager} from "../MonteClmmExecutor.sol";
import {TestBase, checkedAmount} from "./TestBase.sol";

/// Minimal symbolic-friendly ERC-20 without balance branches so Z3 isolates executor logic.
contract SymERC20 {
    mapping(address => uint256) public balanceOf;

    function transfer(address to, uint256 amount) external returns (bool) {
        balanceOf[to] += amount;
        return true;
    }
}

contract SymV3Pool is IUniswapV3Pool {
    address public immutable override token0;
    address public immutable override token1;
    int24 public currentTick;

    constructor(address _t0, address _t1) {
        token0 = _t0;
        token1 = _t1;
    }

    function setTick(int24 t) external {
        currentTick = t;
    }

    function slot0()
        external
        view
        override
        returns (uint160, int24, uint16, uint16, uint16, uint8, bool)
    {
        return (79228162514264337593543950336, currentTick, 0, 1, 1, 0, true);
    }

    function swap(address, bool, int256, uint160, bytes calldata data)
        external
        override
        returns (int256, int256)
    {
        MonteClmmExecutor(payable(msg.sender)).uniswapV3SwapCallback(1, -1, data);
        return (1, -1);
    }

    function mint(address, int24, int24, uint128, bytes calldata data)
        external
        override
        returns (uint256, uint256)
    {
        MonteClmmExecutor(payable(msg.sender)).uniswapV3MintCallback(1, 0, data);
        return (1, 0);
    }

    function burn(int24, int24, uint128) external pure override returns (uint256, uint256) {
        return (1, 0);
    }

    function collect(address, int24, int24, uint128, uint128)
        external
        pure
        override
        returns (uint128, uint128)
    {
        return (1, 0);
    }
}

/// Symbolic-friendly v4 PoolManager with real POOLS_SLOT == 6 extsload storage
/// and configurable symbolic BalanceDelta outputs.
contract SymV4PoolManager is IPoolManager {
    uint256 public constant POOLS_SLOT = 6;

    int128 public addD0;
    int128 public addD1;
    int128 public rem0D0;
    int128 public rem0D1;
    int128 public rem1D0;
    int128 public rem1D1;
    uint256 public remCount;

    function setSlot0(bytes32 poolHash, uint160 sqrtP, int24 tick, uint24 protoFee, uint24 lpFee)
        external
    {
        bytes32 slot = keccak256(abi.encode(poolHash, POOLS_SLOT));
        uint256 w = uint256(sqrtP)
            | (uint256(uint24(tick)) << 160)
            | (uint256(protoFee) << 184)
            | (uint256(lpFee) << 208);
        assembly {
            sstore(slot, w)
        }
    }

    function setRawSlot0(bytes32 poolHash, uint256 rawWord) external {
        bytes32 slot = keccak256(abi.encode(poolHash, POOLS_SLOT));
        assembly {
            sstore(slot, rawWord)
        }
    }

    function setDeltas(
        int128 _addD0,
        int128 _addD1,
        int128 _rem0D0,
        int128 _rem0D1,
        int128 _rem1D0,
        int128 _rem1D1
    ) external {
        addD0 = _addD0;
        addD1 = _addD1;
        rem0D0 = _rem0D0;
        rem0D1 = _rem0D1;
        rem1D0 = _rem1D0;
        rem1D1 = _rem1D1;
        remCount = 0;
    }

    function extsload(bytes32 slot) external view override returns (bytes32 value) {
        assembly {
            value := sload(slot)
        }
    }

    function unlock(bytes calldata data) external override returns (bytes memory) {
        return MonteClmmExecutor(payable(msg.sender)).unlockCallback(data);
    }

    function swap(MonteClmmExecutor.PoolKey memory, SwapParams memory, bytes calldata)
        external
        pure
        override
        returns (int256)
    {
        return _pack(-1, 1);
    }

    function modifyLiquidity(
        MonteClmmExecutor.PoolKey memory,
        ModifyLiquidityParams memory params,
        bytes calldata
    ) external override returns (int256 callerDelta, int256 feesAccrued) {
        if (params.liquidityDelta > 0) {
            callerDelta = _pack(addD0, addD1);
        } else {
            if (remCount == 0) {
                remCount = 1;
                callerDelta = _pack(rem0D0, rem0D1);
            } else {
                remCount += 1;
                callerDelta = _pack(rem1D0, rem1D1);
            }
        }
        feesAccrued = 0;
    }

    address private syncedCurrency;
    uint256 private syncedReserves;

    function sync(address currency) external override {
        syncedCurrency = currency;
        if (currency != address(0)) {
            syncedReserves = SymERC20(currency).balanceOf(address(this));
        }
    }

    function settle() external payable override returns (uint256 paid) {
        if (syncedCurrency == address(0)) {
            paid = msg.value;
        } else {
            require(msg.value == 0);
            paid = SymERC20(syncedCurrency).balanceOf(address(this)) - syncedReserves;
            syncedCurrency = address(0);
        }
        checkedAmount(paid);
    }

    function take(address, address, uint256 amount) external pure override {
        checkedAmount(amount);
    }

    function _pack(int128 a0, int128 a1) private pure returns (int256) {
        return (int256(a0) << 128) | int256(uint256(uint128(a1)));
    }
}

contract ExecutorHarness is MonteClmmExecutor {
    constructor(address owner_, address manager) MonteClmmExecutor(owner_, manager) {}

    function unpackBalanceDelta(int256 delta) external pure returns (int128, int128) {
        return _unpackBalanceDelta(delta);
    }

    function slot0(bytes32 poolHash) external view returns (uint160, int24) {
        return _v4Slot0(poolHash);
    }
}

contract MonteClmmExecutorSymbolic is TestBase {
    address internal constant OWNER = address(0xA11CE);

    SymERC20 internal token0;
    SymERC20 internal token1;
    SymV3Pool internal v3Pool;
    SymV4PoolManager internal pm;
    ExecutorHarness internal exec;

    MonteClmmExecutor.PoolKey internal v4Key;
    bytes32 internal v3Hash;
    bytes32 internal v4Hash;

    function setUp() public {
        token0 = new SymERC20();
        token1 = new SymERC20();
        v3Pool = new SymV3Pool(address(token0), address(token1));
        pm = new SymV4PoolManager();
        exec = new ExecutorHarness(OWNER, address(pm));

        v4Key = MonteClmmExecutor.PoolKey({
            currency0: address(token0),
            currency1: address(token1),
            fee: 500,
            tickSpacing: 10,
            hooks: address(0)
        });
        v3Hash = exec.v3PoolKeyHash(address(v3Pool));
        v4Hash = exec.v4PoolKeyHash(v4Key);

        pm.setSlot0(v4Hash, 79228162514264337593543950336, 0, 0x123456, 3000);
        pm.setDeltas(-1, 0, 1, 0, 1, 0);
    }

    /// Every owner-only entrypoint reverts NotOwner for all symbolic callers != OWNER.
    function check_onlyOwner_access_control(address caller, uint8 fnSel) public {
        vm.assume(caller != OWNER);
        uint256 sel = uint256(fnSel) % 11;

        bytes memory callData;
        if (sel == 0) {
            callData = abi.encodeCall(MonteClmmExecutor.withdraw, (address(token0), 1, caller));
        } else if (sel == 1) {
            callData = abi.encodeCall(MonteClmmExecutor.v3Swap, (address(v3Pool), true, 1, 0, 1));
        } else if (sel == 2) {
            callData = abi.encodeCall(MonteClmmExecutor.v3PlaceLimit, (address(v3Pool), -20, -10, 1, true, 1));
        } else if (sel == 3) {
            callData = abi.encodeCall(MonteClmmExecutor.v3CancelLimit, (address(v3Pool), 1));
        } else if (sel == 4) {
            callData = abi.encodeCall(MonteClmmExecutor.v3ReplaceLimit, (address(v3Pool), 1, 2, -20, -10, 1, true));
        } else if (sel == 5) {
            callData = abi.encodeCall(MonteClmmExecutor.v3CancelAll, (address(v3Pool)));
        } else if (sel == 6) {
            callData = abi.encodeCall(MonteClmmExecutor.v4Swap, (v4Key, true, -1, 0, 1));
        } else if (sel == 7) {
            callData = abi.encodeCall(MonteClmmExecutor.v4PlaceLimit, (v4Key, -20, -10, 1, true, 1));
        } else if (sel == 8) {
            callData = abi.encodeCall(MonteClmmExecutor.v4CancelLimit, (v4Key, 1));
        } else if (sel == 9) {
            callData = abi.encodeCall(MonteClmmExecutor.v4ReplaceLimit, (v4Key, 1, 2, -20, -10, 1, true));
        } else {
            callData = abi.encodeCall(MonteClmmExecutor.v4CancelAll, (v4Key));
        }

        vm.prank(caller);
        (bool ok, bytes memory ret) = address(exec).call(callData);
        assert(!ok);
        assert(ret.length >= 4 && bytes4(ret) == MonteClmmExecutor.NotOwner.selector);
    }

    /// When idle, all 2^160 callers (including v3Pool and v4PoolManager) revert InvalidCallbackCaller.
    function check_callback_authentication(address caller) public {
        vm.prank(caller);
        (bool okSwap, bytes memory retSwap) = address(exec).call(
            abi.encodeCall(MonteClmmExecutor.uniswapV3SwapCallback, (1, 0, abi.encode(address(v3Pool))))
        );
        assert(!okSwap);
        assert(retSwap.length >= 4 && bytes4(retSwap) == MonteClmmExecutor.InvalidCallbackCaller.selector);

        vm.prank(caller);
        (bool okMint, bytes memory retMint) = address(exec).call(
            abi.encodeCall(MonteClmmExecutor.uniswapV3MintCallback, (1, 0, abi.encode(address(v3Pool))))
        );
        assert(!okMint);
        assert(retMint.length >= 4 && bytes4(retMint) == MonteClmmExecutor.InvalidCallbackCaller.selector);

        vm.prank(caller);
        (bool okUnlock, bytes memory retUnlock) = address(exec).call(
            abi.encodeCall(
                MonteClmmExecutor.unlockCallback,
                (abi.encode(MonteClmmExecutor.V4Action.CancelAll, v4Key))
            )
        );
        assert(!okUnlock);
        assert(retUnlock.length >= 4 && bytes4(retUnlock) == MonteClmmExecutor.InvalidCallbackCaller.selector);
    }

    /// Exact post-only tick boundary across full int24 domain with v3 and v4 parity.
    function check_isPostOnly_exact_tick_boundary(
        int24 currentTick,
        int24 tickLower,
        int24 tickUpper,
        bool isBuy
    ) public {
        vm.assume(tickLower < tickUpper);
        v3Pool.setTick(currentTick);
        pm.setSlot0(v4Hash, 79228162514264337593543950336, currentTick, 0xABCDEF, 3000);

        vm.prank(OWNER);
        exec.v3PlaceLimit(address(v3Pool), tickLower, tickUpper, 10, isBuy, 1);
        vm.prank(OWNER);
        exec.v4PlaceLimit(v4Key, tickLower, tickUpper, 10, isBuy, 1);

        (,,,, bool v3Live) = exec.getOrder(v3Hash, 1);
        (,,,, bool v4Live) = exec.getOrder(v4Hash, 1);
        bool expected = isBuy ? (tickUpper <= currentTick) : (tickLower > currentTick);

        assert(v3Live == expected);
        assert(v4Live == expected);
    }

    /// _v4Slot0 sign extension and bit isolation across all 2^256 storage words.
    function check_v4Slot0_sign_extension(uint256 rawWord) public {
        pm.setRawSlot0(v4Hash, rawWord);

        uint160 refSqrt = uint160(rawWord & type(uint160).max);
        int24 refTick;
        assembly {
            refTick := signextend(2, shr(160, rawWord))
        }

        (uint160 sqrtPrice, int24 tick) = exec.slot0(v4Hash);
        assert(sqrtPrice == refSqrt);
        assert(tick == refTick);
    }

    /// v4PlaceLimit never overflows or panics for any int128 delta pair (including type(int128).min).
    function check_v4PlaceLimit_noOverflow(int128 d0, int128 d1) public {
        pm.setDeltas(d0, d1, 0, 0, 0, 0);
        vm.prank(OWNER);
        (bool ok,) = address(exec).call(
            abi.encodeCall(MonteClmmExecutor.v4PlaceLimit, (v4Key, -20, -10, 10, true, 1))
        );
        assert(ok);
        (,,,, bool live) = exec.getOrder(v4Hash, 1);
        assert(live);
    }

    /// Two nonnegative deltas can exceed int128.max after replacement.
    function check_v4ReplaceLimit_wideTake(int128 oldD0, int128 newD0) public {
        vm.assume(oldD0 >= 0 && newD0 >= 0);
        vm.prank(OWNER);
        exec.v4PlaceLimit(v4Key, -20, -10, 10, true, 1);

        pm.setDeltas(newD0, 0, oldD0, 0, 0, 0);
        vm.prank(OWNER);
        (bool ok,) = address(exec).call(
            abi.encodeCall(MonteClmmExecutor.v4ReplaceLimit, (v4Key, 1, 2, -30, -20, 10, true))
        );
        assert(ok);
        (,,,, bool oldLive) = exec.getOrder(v4Hash, 1);
        (,,,, bool newLive) = exec.getOrder(v4Hash, 2);
        assert(!oldLive && newLive);
    }

    /// Two nonnegative removals can exceed int128.max after cancel-all.
    function check_v4CancelAll_wideTake(int128 d0First, int128 d0Second) public {
        vm.assume(d0First >= 0 && d0Second >= 0);
        vm.prank(OWNER);
        exec.v4PlaceLimit(v4Key, -20, -10, 10, true, 1);
        vm.prank(OWNER);
        exec.v4PlaceLimit(v4Key, -30, -20, 10, true, 2);

        pm.setDeltas(-1, 0, d0First, 0, d0Second, 0);
        vm.prank(OWNER);
        (bool ok,) = address(exec).call(abi.encodeCall(MonteClmmExecutor.v4CancelAll, (v4Key)));
        assert(ok);
        assert(exec.activeOrderIds(v4Hash).length == 0);
    }

    /// _removeOrder bijection for length 1 (covers cloid == 0 and uint64.max).
    function check_removeOrder_len1_bijection(uint64 c1) public {
        vm.prank(OWNER);
        exec.v4PlaceLimit(v4Key, -20, -10, 10, true, c1);
        uint64[] memory beforeIds = exec.activeOrderIds(v4Hash);
        assert(beforeIds.length == 1 && beforeIds[0] == c1);

        vm.prank(OWNER);
        exec.v4CancelLimit(v4Key, c1);
        assert(exec.activeOrderIds(v4Hash).length == 0);
        (,,,, bool live) = exec.getOrder(v4Hash, c1);
        assert(!live);
    }

    /// _removeOrder swap-and-pop bijection across head, middle, and tail removal for 3 symbolic cloids.
    function check_removeOrder_swap_and_pop_bijection(
        uint64 c1,
        uint64 c2,
        uint64 c3,
        uint8 choice
    ) public {
        vm.assume(c1 != c2 && c2 != c3 && c1 != c3);

        vm.prank(OWNER);
        exec.v4PlaceLimit(v4Key, -20, -10, 10, true, c1);
        vm.prank(OWNER);
        exec.v4PlaceLimit(v4Key, -20, -10, 10, true, c2);
        vm.prank(OWNER);
        exec.v4PlaceLimit(v4Key, -20, -10, 10, true, c3);

        uint256 firstIdx = uint256(choice) % 3;
        uint64 first;
        uint64 remA;
        uint64 remB;
        if (firstIdx == 0) {
            (first, remA, remB) = (c1, c2, c3);
        } else if (firstIdx == 1) {
            (first, remA, remB) = (c2, c1, c3);
        } else {
            (first, remA, remB) = (c3, c1, c2);
        }

        vm.prank(OWNER);
        exec.v4CancelLimit(v4Key, first);

        uint64[] memory ids2 = exec.activeOrderIds(v4Hash);
        assert(ids2.length == 2);
        assert((ids2[0] == remA && ids2[1] == remB) || (ids2[0] == remB && ids2[1] == remA));
        (,,,, bool lFirst) = exec.getOrder(v4Hash, first);
        (,,,, bool lA) = exec.getOrder(v4Hash, remA);
        (,,,, bool lB) = exec.getOrder(v4Hash, remB);
        assert(!lFirst && lA && lB);

        uint64 second = (choice & 4) == 0 ? remA : remB;
        uint64 third = (choice & 4) == 0 ? remB : remA;

        vm.prank(OWNER);
        exec.v4CancelLimit(v4Key, second);
        uint64[] memory ids1 = exec.activeOrderIds(v4Hash);
        assert(ids1.length == 1 && ids1[0] == third);
        (,,,, bool lSecond) = exec.getOrder(v4Hash, second);
        (,,,, bool lThird) = exec.getOrder(v4Hash, third);
        assert(!lSecond && lThird);

        vm.prank(OWNER);
        exec.v4CancelLimit(v4Key, third);
        assert(exec.activeOrderIds(v4Hash).length == 0);
        (,,,, bool lThirdAfter) = exec.getOrder(v4Hash, third);
        assert(!lThirdAfter);
    }

    /// _unpackBalanceDelta matches Uniswap v4 BalanceDeltaLibrary assembly across all 2^256 inputs.
    function check_unpackBalanceDelta_matches_v4_assembly(int256 packed) public view {
        (int128 sol0, int128 sol1) = exec.unpackBalanceDelta(packed);

        int128 asm0;
        int128 asm1;
        assembly {
            asm0 := sar(128, packed)
            asm1 := signextend(15, packed)
        }
        assert(sol0 == asm0);
        assert(sol1 == asm1);
    }
}
