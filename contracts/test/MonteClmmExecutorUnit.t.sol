// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

import {MonteClmmExecutor, IPoolManager} from "../MonteClmmExecutor.sol";
import {TestBase, Vm} from "./TestBase.sol";
import {
    MockERC20,
    MockNoReturnERC20,
    MockFalseReturnERC20,
    MockRevertingERC20,
    MockRejectNative,
    MockReenteringReceiver,
    MockV3Pool,
    MockV4PoolManager
} from "./Mocks.sol";

contract MonteClmmExecutorUnitTest is TestBase {
    address internal constant OWNER = address(0xA11CE);
    address internal constant ATTACKER = address(0xB0B);
    address internal constant RECIPIENT = address(0xCAFE);
    uint160 internal constant INIT_SQRT = 79228162514264337593543950336; // 2^96
    uint256 internal constant MAX_PAYMENT = uint128(type(int128).max);

    MockERC20 internal token0;
    MockERC20 internal token1;
    MockV3Pool internal v3Pool;
    MockV4PoolManager internal pm;
    MonteClmmExecutor internal exec;

    MonteClmmExecutor.PoolKey internal v4Erc20Key;
    MonteClmmExecutor.PoolKey internal v4NativeKey;
    bytes32 internal v3Hash;
    bytes32 internal v4Erc20Hash;
    bytes32 internal v4NativeHash;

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

    function setUp() public {
        token0 = new MockERC20("WMON", 18);
        token1 = new MockERC20("USDC", 6);
        v3Pool = new MockV3Pool(address(token0), address(token1), INIT_SQRT, -323210);
        pm = new MockV4PoolManager();
        exec = new MonteClmmExecutor(OWNER, address(pm));

        v4Erc20Key = MonteClmmExecutor.PoolKey({
            currency0: address(token0),
            currency1: address(token1),
            fee: 500,
            tickSpacing: 10,
            hooks: address(0)
        });
        v4NativeKey = MonteClmmExecutor.PoolKey({
            currency0: address(0),
            currency1: address(token1),
            fee: 500,
            tickSpacing: 10,
            hooks: address(0)
        });

        v3Hash = exec.v3PoolKeyHash(address(v3Pool));
        v4Erc20Hash = exec.v4PoolKeyHash(v4Erc20Key);
        v4NativeHash = exec.v4PoolKeyHash(v4NativeKey);

        pm.setPoolSlot0(v4Erc20Hash, INIT_SQRT, -323210, 0x001234, 500);
        pm.setPoolSlot0(v4NativeHash, INIT_SQRT, -323210, 0x000500, 3000);

        token0.mint(address(exec), 1e30);
        token1.mint(address(exec), 1e30);
        token0.mint(address(v3Pool), 1e30);
        token1.mint(address(v3Pool), 1e30);
        token0.mint(address(pm), 1e30);
        token1.mint(address(pm), 1e30);
        vm.deal(address(exec), 1000 ether);
        vm.deal(address(pm), 1000 ether);
    }

    function test_onlyOwner_allEntrypoints() public {
        bytes4 err = MonteClmmExecutor.NotOwner.selector;
        vm.startPrank(ATTACKER);

        vm.expectRevert(err);
        exec.withdraw(address(0), 1, ATTACKER);

        vm.expectRevert(err);
        exec.v3Swap(address(v3Pool), true, 100, openLimit(true), 1);

        vm.expectRevert(err);
        exec.v3PlaceLimit(address(v3Pool), -323300, -323240, 100, true, 1);

        vm.expectRevert(err);
        exec.v3CancelLimit(address(v3Pool), 1);

        vm.expectRevert(err);
        exec.v3ReplaceLimit(address(v3Pool), 1, 2, -323300, -323240, 100, true);

        vm.expectRevert(err);
        exec.v3CancelAll(address(v3Pool));

        vm.expectRevert(err);
        exec.v4Swap(v4Erc20Key, true, -100, openLimit(true), 1);

        vm.expectRevert(err);
        exec.v4PlaceLimit(v4Erc20Key, -323300, -323240, 100, true, 1);

        vm.expectRevert(err);
        exec.v4CancelLimit(v4Erc20Key, 1);

        vm.expectRevert(err);
        exec.v4ReplaceLimit(v4Erc20Key, 1, 2, -323300, -323240, 100, true);

        vm.expectRevert(err);
        exec.v4CancelAll(v4Erc20Key);

        vm.stopPrank();
    }

    function test_zeroAddress_constructorAndWithdraw() public {
        bytes4 err = MonteClmmExecutor.ZeroAddress.selector;
        vm.expectRevert(err);
        new MonteClmmExecutor(address(0), address(pm));

        // v3-only deployment without a v4 PoolManager remains valid.
        MonteClmmExecutor v3Only = new MonteClmmExecutor(OWNER, address(0));
        assertEq(v3Only.owner(), OWNER, "v3-only owner mismatch");

        vm.startPrank(OWNER);
        vm.expectRevert(err);
        exec.withdraw(address(0), 1 ether, address(0));

        vm.expectRevert(err);
        exec.withdraw(address(token0), 100, address(0));
        vm.stopPrank();
    }

    function test_callbackAuthentication_directAndReentrant() public {
        bytes4 err = MonteClmmExecutor.InvalidCallbackCaller.selector;

        vm.startPrank(ATTACKER);
        vm.expectRevert(err);
        exec.uniswapV3SwapCallback(100, 0, abi.encode(address(v3Pool)));

        vm.expectRevert(err);
        exec.uniswapV3MintCallback(100, 0, abi.encode(address(v3Pool)));

        vm.expectRevert(err);
        exec.unlockCallback(abi.encode(MonteClmmExecutor.V4Action.CancelAll, v4Erc20Key));
        vm.stopPrank();

        // Real v3 pool cannot call callbacks when _activeV3Pool is cleared.
        vm.expectRevert(err);
        v3Pool.forceCallSwapCallback(address(exec), 100, 0, abi.encode(address(v3Pool)));

        vm.expectRevert(err);
        v3Pool.forceCallMintCallback(address(exec), 100, 0, abi.encode(address(v3Pool)));

        // Third-party reentrant callback spoof during an active v3 swap reverts.
        ReentrantThirdPartyPool rogue = new ReentrantThirdPartyPool(address(token0), address(token1), exec);
        token0.mint(address(rogue), 1e18);
        token1.mint(address(rogue), 1e18);
        vm.prank(OWNER);
        exec.v3Swap(address(rogue), true, 100, openLimit(true), 99);
        assertFalse(rogue.spoofedSwapCallbackSucceeded(), "third-party reentrant swap callback succeeded");
        assertFalse(rogue.spoofedMintCallbackSucceeded(), "third-party reentrant mint callback succeeded");

        // Unsolicited unlockCallback from v4PoolManager reverts InvalidCallbackCaller when idle,
        // both when PoolManager is locked and during a third-party unlock.
        vm.prank(OWNER);
        exec.v4PlaceLimit(v4Erc20Key, -323300, -323220, 100, true, 1);

        bytes memory cancelPayload = abi.encode(MonteClmmExecutor.V4Action.CancelLimit, v4Erc20Key, uint64(1));
        vm.expectRevert(err);
        pm.forceCallUnlockCallback(address(exec), cancelPayload);

        vm.expectRevert(err);
        pm.unlockAndCall(address(exec), cancelPayload);
        assertEq(exec.activeOrderIds(v4Erc20Hash).length, 1, "unsolicited unlockCallback canceled resting order");

        // Reentrant second unlockCallback from v4PoolManager mid-unlock is also rejected.
        pm.setReenterUnlockOnSwap(cancelPayload);
        vm.prank(OWNER);
        exec.v4Swap(v4Erc20Key, true, -50, openLimit(true), 2);
        assertFalse(pm.reenterSucceeded(), "reentrant unlockCallback succeeded");
        assertEq(exec.activeOrderIds(v4Erc20Hash).length, 1, "reentrant unlockCallback canceled resting order");
    }

    function test_validationErrors_v3AndV4() public {
        vm.startPrank(OWNER);

        vm.expectRevert(MonteClmmExecutor.InvalidTickRange.selector);
        exec.v3PlaceLimit(address(v3Pool), -100, -100, 10, true, 1);

        vm.expectRevert(MonteClmmExecutor.InvalidTickRange.selector);
        exec.v3PlaceLimit(address(v3Pool), -90, -100, 10, true, 1);

        vm.expectRevert(MonteClmmExecutor.InvalidLiquidity.selector);
        exec.v3PlaceLimit(address(v3Pool), -323300, -323220, 0, true, 1);

        exec.v3PlaceLimit(address(v3Pool), -323300, -323220, 100, true, 1);

        vm.expectRevert(MonteClmmExecutor.DuplicateOrderId.selector);
        exec.v3PlaceLimit(address(v3Pool), -323400, -323320, 100, true, 1);

        vm.expectRevert(MonteClmmExecutor.DuplicateTickRange.selector);
        exec.v3PlaceLimit(address(v3Pool), -323300, -323220, 100, true, 2);

        // v4 shares tick/liquidity/cloid checks but permits duplicate tick ranges via salt = cloid.
        vm.expectRevert(MonteClmmExecutor.InvalidTickRange.selector);
        exec.v4PlaceLimit(v4Erc20Key, 50, 50, 10, false, 10);

        vm.expectRevert(MonteClmmExecutor.InvalidLiquidity.selector);
        exec.v4PlaceLimit(v4Erc20Key, -323300, -323220, 0, true, 10);

        exec.v4PlaceLimit(v4Erc20Key, -323300, -323220, 100, true, 10);

        vm.expectRevert(MonteClmmExecutor.DuplicateOrderId.selector);
        exec.v4PlaceLimit(v4Erc20Key, -323400, -323320, 100, true, 10);

        exec.v4PlaceLimit(v4Erc20Key, -323300, -323220, 200, true, 11);
        assertEq(exec.activeOrderIds(v4Erc20Hash).length, 2, "v4 should allow same range with new cloid");

        vm.stopPrank();
    }

    function test_postOnlyExactTickBoundaries_negativeZeroPositive() public {
        int24[5] memory ticks = [int24(-887270), int24(-323210), int24(-1), int24(0), int24(887260)];
        uint64 cloid = 1;

        vm.startPrank(OWNER);
        for (uint256 i = 0; i < ticks.length; i++) {
            int24 cur = ticks[i];
            v3Pool.setSlot0(INIT_SQRT, cur);
            pm.setPoolSlot0(v4Erc20Hash, INIT_SQRT, cur, 0xABCDEF, 3000);

            // Buy: tickUpper == cur accepted, tickUpper == cur + 1 rejected (code 1).
            exec.v3PlaceLimit(address(v3Pool), cur - 2, cur, 50, true, cloid);
            exec.v4PlaceLimit(v4Erc20Key, cur - 2, cur, 50, true, cloid);
            cloid++;

            vm.expectEmit(true, true, false, true, address(exec));
            emit LimitRejected(v3Hash, cloid, 1);
            (uint256 a0, uint256 a1) = exec.v3PlaceLimit(address(v3Pool), cur - 1, cur + 1, 50, true, cloid);
            assertEq(a0, 0);
            assertEq(a1, 0);

            vm.expectEmit(true, true, false, true, address(exec));
            emit LimitRejected(v4Erc20Hash, cloid, 1);
            exec.v4PlaceLimit(v4Erc20Key, cur - 1, cur + 1, 50, true, cloid);
            (,,,, bool liveV4) = exec.getOrder(v4Erc20Hash, cloid);
            assertFalse(liveV4, "rejected v4 buy should not be live");
            cloid++;

            // Sell: tickLower == cur + 1 accepted, tickLower == cur rejected (code 1).
            exec.v3PlaceLimit(address(v3Pool), cur + 1, cur + 3, 50, false, cloid);
            exec.v4PlaceLimit(v4Erc20Key, cur + 1, cur + 3, 50, false, cloid);
            cloid++;

            vm.expectEmit(true, true, false, true, address(exec));
            emit LimitRejected(v3Hash, cloid, 1);
            exec.v3PlaceLimit(address(v3Pool), cur, cur + 2, 50, false, cloid);

            vm.expectEmit(true, true, false, true, address(exec));
            emit LimitRejected(v4Erc20Hash, cloid, 1);
            exec.v4PlaceLimit(v4Erc20Key, cur, cur + 2, 50, false, cloid);
            cloid++;

            exec.v3CancelAll(address(v3Pool));
            exec.v4CancelAll(v4Erc20Key);
        }
        vm.stopPrank();
    }

    function test_swapsRevertOnDebitWithoutOutput() public {
        vm.startPrank(OWNER);
        for (uint256 i = 0; i < 2; ++i) {
            bool zeroForOne = i == 0;
            int128 input0 = zeroForOne ? int128(10) : int128(0);
            int128 input1 = zeroForOne ? int128(0) : int128(10);
            v3Pool.setCustomSwap(input0, input1, INIT_SQRT, -323220);
            vm.expectRevert(MonteClmmExecutor.ZeroOutputDebit.selector);
            exec.v3Swap(address(v3Pool), zeroForOne, 10, openLimit(zeroForOne), 1);
            pm.setNextSwapOverride(-input0, -input1, INIT_SQRT, -323220);
            vm.expectRevert(MonteClmmExecutor.ZeroOutputDebit.selector);
            exec.v4Swap(v4Erc20Key, zeroForOne, -10, openLimit(zeroForOne), 2);
        }
        pm.setNextSwapOverride(0, 0, INIT_SQRT, -323220);
        exec.v4Swap(v4Erc20Key, true, -10, openLimit(true), 3);
        vm.stopPrank();
    }

    function test_v3AndV4Swap_deltaSignNormalization_andNativeMon() public {
        vm.startPrank(OWNER);

        // zeroForOne = true: pay 500 token0, receive 1200 token1.
        // v3 pool returns (+500, -1200); executor normalizes to (-500, +1200).
        v3Pool.setCustomSwap(500, -1200, INIT_SQRT + 7, -323220);
        vm.expectEmit(true, true, false, true, address(exec));
        emit SwapExecuted(v3Hash, 1, -500, 1200, INIT_SQRT + 7, -323220);
        (int256 v3a0, int256 v3a1) = exec.v3Swap(address(v3Pool), true, 500, openLimit(true), 1);
        assertEq(v3a0, -500);
        assertEq(v3a1, 1200);

        pm.setNextSwapOverride(-500, 1200, INIT_SQRT + 7, -323220);
        vm.expectEmit(true, true, false, true, address(exec));
        emit SwapExecuted(v4Erc20Hash, 1, -500, 1200, INIT_SQRT + 7, -323220);
        exec.v4Swap(v4Erc20Key, true, -500, openLimit(true), 1);

        // Native MON currency0: receive 2 ether MON, pay 50000 token1.
        uint256 ethBefore = address(exec).balance;
        uint256 t1Before = token1.balanceOf(address(exec));
        pm.setNextSwapOverride(int128(int256(2 ether)), -50000, INIT_SQRT + 9, -323100);
        vm.expectEmit(true, true, false, true, address(exec));
        emit SwapExecuted(v4NativeHash, 2, int256(2 ether), -50000, INIT_SQRT + 9, -323100);
        exec.v4Swap(v4NativeKey, false, int256(2 ether), openLimit(false), 2);
        assertEq(address(exec).balance, ethBefore + 2 ether, "native MON take failed");
        assertEq(token1.balanceOf(address(exec)), t1Before - 50000, "token1 settle failed");

        // Native MON currency0: pay 1 ether MON, receive 25000 token1.
        ethBefore = address(exec).balance;
        pm.setNextSwapOverride(-int128(int256(1 ether)), 25000, INIT_SQRT + 5, -323150);
        exec.v4Swap(v4NativeKey, true, -int256(1 ether), openLimit(true), 3);
        assertEq(address(exec).balance, ethBefore - 1 ether, "native MON settle failed");

        vm.stopPrank();
    }

    function test_swapWithAPassedLimit_reportsZeroWithoutReverting() public {
        vm.startPrank(OWNER);
        uint256 balance0 = token0.balanceOf(address(exec));
        uint256 balance1 = token1.balanceOf(address(exec));
        (, int24 tick,,,,,) = v3Pool.slot0();
        for (uint64 i = 0; i < 4; i++) {
            bool zeroForOne = i < 2;
            // The pool's own price, then one step past it.
            uint160 limit = INIT_SQRT;
            if (i % 2 == 1) limit = zeroForOne ? limit + 1 : limit - 1;

            vm.expectEmit(true, true, false, true, address(exec));
            emit SwapExecuted(v3Hash, i, 0, 0, INIT_SQRT, tick);
            (int256 a0, int256 a1) = exec.v3Swap(address(v3Pool), zeroForOne, 100, limit, i);
            assertEq(a0, 0);
            assertEq(a1, 0);

            vm.expectEmit(true, true, false, true, address(exec));
            emit SwapExecuted(v4Erc20Hash, i, 0, 0, INIT_SQRT, tick);
            exec.v4Swap(v4Erc20Key, zeroForOne, -100, limit, i);
        }
        assertEq(token0.balanceOf(address(exec)), balance0, "token0 moved");
        assertEq(token1.balanceOf(address(exec)), balance1, "token1 moved");

        // One step before the pool's price still swaps.
        (int256 filled0, int256 filled1) = exec.v3Swap(address(v3Pool), true, 100, INIT_SQRT - 1, 9);
        assertEq(filled0, -100);
        assertEq(filled1, 100);
        exec.v4Swap(v4Erc20Key, true, -100, INIT_SQRT - 1, 9);
        assertEq(token0.balanceOf(address(exec)), balance0 - 200, "v4 did not swap");
        vm.stopPrank();
    }

    function test_v3ReplaceLimit_edgeCases() public {
        vm.startPrank(OWNER);

        // Non-live oldCloid emits LimitRejected(newCloid, 2) without reverting.
        vm.expectEmit(true, true, false, true, address(exec));
        emit LimitRejected(v3Hash, 2, 2);
        exec.v3ReplaceLimit(address(v3Pool), 99, 2, -323300, -323220, 100, true);

        exec.v3PlaceLimit(address(v3Pool), -323300, -323220, 100, true, 1);
        exec.v3PlaceLimit(address(v3Pool), -323400, -323320, 200, true, 2);

        // oldCloid == newCloid reverts DuplicateOrderId and leaves parent live.
        vm.expectRevert(MonteClmmExecutor.DuplicateOrderId.selector);
        exec.v3ReplaceLimit(address(v3Pool), 1, 1, -323500, -323420, 150, true);
        (,,,, bool live1) = exec.getOrder(v3Hash, 1);
        assertTrue(live1, "parent should remain live after oldCloid == newCloid revert");

        // Post-only crossing emits LimitRejected(newCloid, 1) and leaves parent resting.
        vm.expectEmit(true, true, false, true, address(exec));
        emit LimitRejected(v3Hash, 3, 1);
        exec.v3ReplaceLimit(address(v3Pool), 1, 3, -323250, -323200, 150, true);
        (,,,, live1) = exec.getOrder(v3Hash, 1);
        assertTrue(live1, "parent must stay live after post-only rejection");
        (,,,, bool live3) = exec.getOrder(v3Hash, 3);
        assertFalse(live3, "rejected child must not be live");

        // Colliding with sibling range reverts DuplicateTickRange before invoking burn.
        v3Pool.setRevertOnBurn(true);
        vm.expectRevert(MonteClmmExecutor.DuplicateTickRange.selector);
        exec.v3ReplaceLimit(address(v3Pool), 1, 4, -323400, -323320, 150, true);
        v3Pool.setRevertOnBurn(false);
        (,,,, live1) = exec.getOrder(v3Hash, 1);
        assertTrue(live1, "parent must remain live after DuplicateTickRange revert");

        // Replacing onto parent's own tick range succeeds and keeps the range occupied.
        v3Pool.setPositionFees(address(exec), -323300, -323220, 0, 7);
        vm.expectEmit(true, true, true, true, address(exec));
        emit LimitReplaced(v3Hash, 1, 5, -323300, -323220, 250, 0, 100, 0, 7, 0, 250);
        exec.v3ReplaceLimit(address(v3Pool), 1, 5, -323300, -323220, 250, true);
        (,,,, live1) = exec.getOrder(v3Hash, 1);
        (,, uint128 liq5,, bool live5) = exec.getOrder(v3Hash, 5);
        assertFalse(live1);
        assertTrue(live5);
        assertEq(liq5, 250);

        // Occupancy flag must remain set after same-range replace.
        vm.expectRevert(MonteClmmExecutor.DuplicateTickRange.selector);
        exec.v3PlaceLimit(address(v3Pool), -323300, -323220, 50, true, 6);

        vm.stopPrank();
    }

    function test_v3ReplaceLimit_crossedOccupiedRangeRejectsWithoutBurn() public {
        vm.startPrank(OWNER);
        exec.v3PlaceLimit(address(v3Pool), -323400, -323320, 100, true, 1);
        exec.v3PlaceLimit(address(v3Pool), -323300, -323220, 200, true, 2);
        v3Pool.setSlot0(INIT_SQRT, -323230);
        v3Pool.setRevertOnBurn(true);

        vm.expectEmit(true, true, false, true, address(exec));
        emit LimitRejected(v3Hash, 3, 1);
        exec.v3ReplaceLimit(address(v3Pool), 1, 3, -323300, -323220, 150, true);
        vm.stopPrank();

        (,,,, bool parent) = exec.getOrder(v3Hash, 1);
        (,,,, bool sibling) = exec.getOrder(v3Hash, 2);
        (,,,, bool child) = exec.getOrder(v3Hash, 3);
        assertTrue(parent && sibling && !child);
    }

    function test_v4ReplaceLimit_netting_nativeMon() public {
        vm.startPrank(OWNER);

        uint256 ethStart = address(exec).balance;
        exec.v4PlaceLimit(v4NativeKey, -323200, -323100, 1 ether, false, 1);
        assertEq(address(exec).balance, ethStart - 1 ether);

        vm.expectRevert(MonteClmmExecutor.DuplicateOrderId.selector);
        exec.v4ReplaceLimit(v4NativeKey, 1, 1, -323190, -323090, 1 ether, false);

        vm.expectEmit(true, true, false, true, address(exec));
        emit LimitRejected(v4NativeHash, 2, 1);
        exec.v4ReplaceLimit(v4NativeKey, 1, 2, -323210, -323100, 1 ether, false);
        (,,,, bool live1) = exec.getOrder(v4NativeHash, 1);
        assertTrue(live1);

        // Burn 1 ether + 0.1 ether fee = +1.1 ether, mint 1.5 ether = -1.5 ether -> net -0.4 ether settled.
        pm.setPositionFees(v4NativeHash, address(exec), -323200, -323100, bytes32(uint256(1)), int128(int256(0.1 ether)), 0);
        uint256 ethBefore = address(exec).balance;
        exec.v4ReplaceLimit(v4NativeKey, 1, 3, -323180, -323080, 1.5 ether, false);
        assertEq(address(exec).balance, ethBefore - 0.4 ether, "net native settle mismatch");

        // Burn 1.5 ether, mint 0.5 ether -> net +1.0 ether taken.
        ethBefore = address(exec).balance;
        exec.v4ReplaceLimit(v4NativeKey, 3, 4, -323180, -323080, 0.5 ether, false);
        assertEq(address(exec).balance, ethBefore + 1.0 ether, "net native take mismatch");

        vm.stopPrank();
    }

    function test_v4ReplaceLimit_zeroNetSkipsSettlement() public {
        vm.startPrank(OWNER);
        exec.v4PlaceLimit(v4Erc20Key, -323300, -323220, 100, true, 1);
        vm.expectCall(address(pm), abi.encodePacked(IPoolManager.take.selector), 0);
        vm.expectCall(address(pm), abi.encodePacked(IPoolManager.sync.selector), 0);
        vm.expectCall(address(pm), abi.encodeCall(IPoolManager.settle, ()), 0);
        exec.v4ReplaceLimit(v4Erc20Key, 1, 2, -323400, -323320, 100, true);
        vm.stopPrank();
        (,,,, bool live) = exec.getOrder(v4Erc20Hash, 2);
        assertTrue(live);
    }

    function test_v4ReplaceLimit_takeAtCap() public {
        token0.mint(address(pm), MAX_PAYMENT);
        vm.startPrank(OWNER);
        exec.v4PlaceLimit(v4Erc20Key, -323300, -323220, 100, true, 1);
        uint256 beforeBalance = token0.balanceOf(address(exec));
        pm.setNextRemoveOverride(type(int128).max - 1, 0, 0, 0, false);
        pm.setNextModifyOverride(1, 0, 0, 0);
        vm.expectCall(address(pm), abi.encodePacked(IPoolManager.take.selector), 1);
        exec.v4ReplaceLimit(v4Erc20Key, 1, 2, -323300, -323220, 100, true);
        vm.stopPrank();
        assertEq(token0.balanceOf(address(exec)), beforeBalance + MAX_PAYMENT);
    }

    function test_v4ReplaceLimit_wideTake() public {
        token0.mint(address(pm), 2 * MAX_PAYMENT);
        vm.startPrank(OWNER);
        exec.v4PlaceLimit(v4Erc20Key, -323300, -323220, 100, true, 1);
        uint256 beforeBalance = token0.balanceOf(address(exec));
        pm.setNextRemoveOverride(type(int128).max, 0, 0, 0, false);
        pm.setNextModifyOverride(type(int128).max, 0, 0, 0);
        vm.expectCall(address(pm), abi.encodePacked(IPoolManager.take.selector), 2);
        exec.v4ReplaceLimit(v4Erc20Key, 1, 2, -323300, -323220, 100, true);
        vm.stopPrank();
        assertEq(token0.balanceOf(address(exec)), beforeBalance + 2 * MAX_PAYMENT);
    }

    function test_v4ReplaceLimit_twoMinDeltasNeedThreePayments() public {
        uint256 debt = 1 << 128;
        token0.mint(address(exec), debt);
        vm.startPrank(OWNER);
        exec.v4PlaceLimit(v4Erc20Key, -323300, -323220, 100, true, 1);
        uint256 beforeBalance = token0.balanceOf(address(exec));
        pm.setNextRemoveOverride(type(int128).min, 0, 0, 0, false);
        pm.setNextModifyOverride(type(int128).min, 0, 0, 0);
        vm.expectCall(address(pm), abi.encodeCall(IPoolManager.sync, (address(token0))), 3);
        vm.expectCall(address(pm), abi.encodeCall(IPoolManager.settle, ()), 3);
        vm.expectEmit(true, true, true, true, address(exec));
        emit LimitReplaced(v4Erc20Hash, 1, 2, -323300, -323220, 100, 0, 0, 0, 0, 1 << 127, 0);
        exec.v4ReplaceLimit(v4Erc20Key, 1, 2, -323300, -323220, 100, true);
        vm.stopPrank();
        assertEq(token0.balanceOf(address(exec)), beforeBalance - debt);
    }

    function test_v4CancelAll_takeOneAboveCap() public {
        uint256 credit = 1 << 127;
        token0.mint(address(pm), credit);
        vm.startPrank(OWNER);
        exec.v4PlaceLimit(v4Erc20Key, -323300, -323220, 100, true, 1);
        exec.v4PlaceLimit(v4Erc20Key, -323400, -323320, 100, true, 2);
        uint256 beforeBalance = token0.balanceOf(address(exec));
        pm.setNextRemoveOverride(1 << 126, 0, 0, 0, true);
        vm.expectCall(address(pm), abi.encodePacked(IPoolManager.take.selector), 2);
        exec.v4CancelAll(v4Erc20Key);
        assertEq(exec.activeOrderIds(v4Erc20Hash).length, 0);
        assertEq(token0.balanceOf(address(exec)), beforeBalance + credit);

        // Empty cancelAll is a clean no-op.
        exec.v4CancelAll(v4Erc20Key);
        exec.v3CancelAll(address(v3Pool));
        vm.stopPrank();
    }

    function test_v4CancelAll_wideDebtCurrency1() public {
        uint256 debt = 3 * MAX_PAYMENT;
        token1.mint(address(exec), debt);
        vm.startPrank(OWNER);
        for (uint64 id = 1; id <= 3; id++) {
            exec.v4PlaceLimit(v4Erc20Key, -323300, -323220, 100, true, id);
        }
        uint256 beforeBalance = token1.balanceOf(address(exec));
        pm.setNextRemoveOverride(0, -type(int128).max, 0, 0, true);
        vm.expectCall(address(pm), abi.encodeCall(IPoolManager.sync, (address(token1))), 3);
        vm.expectCall(address(pm), abi.encodeCall(IPoolManager.settle, ()), 3);
        exec.v4CancelAll(v4Erc20Key);
        vm.stopPrank();
        assertEq(exec.activeOrderIds(v4Erc20Hash).length, 0);
        assertEq(token1.balanceOf(address(exec)), beforeBalance - debt);
    }

    function test_v4PlaceLimit_payAtCap() public {
        token0.mint(address(exec), MAX_PAYMENT);
        uint256 beforeBalance = token0.balanceOf(address(exec));
        pm.setNextModifyOverride(-type(int128).max, 0, 0, 0);
        vm.expectCall(address(pm), abi.encodeCall(IPoolManager.settle, ()), 1);
        vm.prank(OWNER);
        exec.v4PlaceLimit(v4Erc20Key, -323300, -323220, 100, true, 1);
        assertEq(token0.balanceOf(address(exec)), beforeBalance - MAX_PAYMENT);
    }

    function test_v4PlaceLimit_payOneAboveCap() public {
        uint256 debt = 1 << 127;
        token0.mint(address(exec), debt);
        uint256 beforeBalance = token0.balanceOf(address(exec));
        pm.setNextModifyOverride(type(int128).min, 0, 0, 0);
        vm.expectCall(address(pm), abi.encodeCall(IPoolManager.sync, (address(token0))), 2);
        vm.expectCall(address(pm), abi.encodeCall(IPoolManager.settle, ()), 2);
        vm.expectEmit(true, true, false, true, address(exec));
        emit LimitPlaced(v4Erc20Hash, 1, -323300, -323220, 100, debt, 0);
        vm.prank(OWNER);
        exec.v4PlaceLimit(v4Erc20Key, -323300, -323220, 100, true, 1);
        assertEq(token0.balanceOf(address(exec)), beforeBalance - debt);
    }

    function test_v4Swap_wideNativePayment() public {
        uint256 debt = 1 << 127;
        vm.deal(address(exec), debt);
        // An earlier token sync in the same transaction must not affect a MON payment.
        pm.sync(address(token1));
        pm.setNextSwapOverride(type(int128).min, 1, INIT_SQRT, -323210);
        vm.expectCall(address(pm), abi.encodeCall(IPoolManager.settle, ()), 2);
        vm.prank(OWNER);
        exec.v4Swap(v4NativeKey, true, -int256(debt), openLimit(true), 1);
        assertEq(address(exec).balance, 0);
    }

    function test_v4CancelAll_wideNativeTake() public {
        uint256 credit = 1 << 127;
        vm.deal(address(pm), credit);
        vm.startPrank(OWNER);
        exec.v4PlaceLimit(v4NativeKey, -323300, -323220, 100, true, 1);
        exec.v4PlaceLimit(v4NativeKey, -323400, -323320, 100, true, 2);
        uint256 beforeBalance = address(exec).balance;
        pm.setNextRemoveOverride(1 << 126, 0, 0, 0, true);
        vm.expectCall(address(pm), abi.encodePacked(IPoolManager.take.selector), 2);
        exec.v4CancelAll(v4NativeKey);
        vm.stopPrank();
        assertEq(address(exec).balance, beforeBalance + credit);
        assertEq(address(pm).balance, 0);
    }

    function test_cancelFeeClamping_v3AndV4_andNotLive() public {
        vm.startPrank(OWNER);

        vm.expectEmit(true, true, false, true, address(exec));
        emit LimitRejected(v3Hash, 77, 2);
        exec.v3CancelLimit(address(v3Pool), 77);

        vm.expectEmit(true, true, false, true, address(exec));
        emit LimitRejected(v4Erc20Hash, 77, 2);
        exec.v4CancelLimit(v4Erc20Key, 77);

        // v3: collected < burn amount clamps fee to 0 without underflow.
        exec.v3PlaceLimit(address(v3Pool), -323300, -323220, 1000, true, 1);
        v3Pool.setCollectCap(0, 900);
        vm.expectEmit(true, true, false, true, address(exec));
        emit LimitCanceled(v3Hash, 1, 0, 1000, 0, 0);
        (uint256 a0, uint256 a1, uint256 f0, uint256 f1) = exec.v3CancelLimit(address(v3Pool), 1);
        assertEq(a0, 0);
        assertEq(a1, 1000);
        assertEq(f0, 0);
        assertEq(f1, 0);
        v3Pool.clearCollectCap();

        // v4: feesAccrued > callerDelta clamps emitted fee to realized receipt (500, not 800).
        exec.v4PlaceLimit(v4Erc20Key, -323300, -323220, 1000, true, 2);
        pm.setNextRemoveOverride(0, 500, 0, 800, false);
        vm.expectEmit(true, true, false, true, address(exec));
        emit LimitCanceled(v4Erc20Hash, 2, 0, 0, 0, 500);
        exec.v4CancelLimit(v4Erc20Key, 2);

        // v4: negative callerDelta with positive feesAccrued clamps fee to 0 and settles cleanly.
        exec.v4PlaceLimit(v4Erc20Key, -323300, -323220, 1000, true, 3);
        uint256 t1Before = token1.balanceOf(address(exec));
        pm.setNextRemoveOverride(0, -25, 0, 100, false);
        vm.expectEmit(true, true, false, true, address(exec));
        emit LimitCanceled(v4Erc20Hash, 3, 0, 0, 0, 0);
        exec.v4CancelLimit(v4Erc20Key, 3);
        assertEq(token1.balanceOf(address(exec)), t1Before - 25);

        // v4ReplaceLimit also emits clamped oldFee0/oldFee1.
        exec.v4PlaceLimit(v4Erc20Key, -323300, -323220, 1000, true, 4);
        pm.setNextRemoveOverride(300, 0, 700, 0, false);
        vm.expectEmit(true, true, true, true, address(exec));
        emit LimitReplaced(v4Erc20Hash, 4, 5, -323300, -323220, 1000, 0, 0, 300, 0, 0, 1000);
        exec.v4ReplaceLimit(v4Erc20Key, 4, 5, -323300, -323220, 1000, true);

        vm.stopPrank();
    }

    function test_nonStandardERC20s() public {
        MockNoReturnERC20 usdt = new MockNoReturnERC20();
        MockFalseReturnERC20 falseTok = new MockFalseReturnERC20();
        MockRevertingERC20 revTok = new MockRevertingERC20();

        usdt.mint(address(exec), 1e18);
        falseTok.mint(address(exec), 1e18);

        MockV3Pool usdtV3 = new MockV3Pool(address(usdt), address(token1), INIT_SQRT, 0);
        usdt.mint(address(usdtV3), 1e18);
        token1.mint(address(usdtV3), 1e18);

        MonteClmmExecutor.PoolKey memory usdtV4Key = MonteClmmExecutor.PoolKey({
            currency0: address(usdt),
            currency1: address(token1),
            fee: 500,
            tickSpacing: 10,
            hooks: address(0)
        });
        pm.setPoolSlot0(exec.v4PoolKeyHash(usdtV4Key), INIT_SQRT, 0, 0, 500);
        usdt.mint(address(pm), 1e18);

        vm.startPrank(OWNER);

        exec.withdraw(address(usdt), 100, RECIPIENT);
        assertEq(usdt.balanceOf(RECIPIENT), 100);
        exec.v3Swap(address(usdtV3), true, 50, openLimit(true), 1);
        exec.v3PlaceLimit(address(usdtV3), 100, 200, 50, false, 2);
        exec.v4PlaceLimit(usdtV4Key, 100, 200, 50, false, 3);

        vm.expectRevert(MonteClmmExecutor.TransferFailed.selector);
        exec.withdraw(address(falseTok), 10, RECIPIENT);

        vm.expectRevert(MonteClmmExecutor.TransferFailed.selector);
        exec.withdraw(address(revTok), 10, RECIPIENT);

        MockV3Pool falseV3 = new MockV3Pool(address(falseTok), address(token1), INIT_SQRT, 0);
        token1.mint(address(falseV3), 1e18);
        vm.expectRevert(MonteClmmExecutor.TransferFailed.selector);
        exec.v3Swap(address(falseV3), true, 10, openLimit(true), 4);

        vm.stopPrank();
    }

    function test_nativeMonCustody_withdrawAndReentrancy() public {
        uint256 beforeBal = address(exec).balance;
        (bool sent,) = address(exec).call{value: 5 ether}("");
        assertTrue(sent, "receive() failed");
        assertEq(address(exec).balance, beforeBal + 5 ether);

        vm.startPrank(OWNER);

        uint256 recBefore = RECIPIENT.balance;
        exec.withdraw(address(0), 2 ether, RECIPIENT);
        assertEq(RECIPIENT.balance, recBefore + 2 ether);

        MockRejectNative rejecter = new MockRejectNative();
        vm.expectRevert(MonteClmmExecutor.TransferFailed.selector);
        exec.withdraw(address(0), 1 ether, address(rejecter));

        vm.expectRevert(MonteClmmExecutor.TransferFailed.selector);
        exec.withdraw(address(0), address(exec).balance + 1, RECIPIENT);

        MockReenteringReceiver reenterer = new MockReenteringReceiver(exec);
        exec.withdraw(address(0), 1 ether, address(reenterer));
        assertTrue(reenterer.attempted(), "reentry was not attempted");
        assertFalse(reenterer.reenterSucceeded(), "reentry should fail NotOwner");

        vm.stopPrank();
    }

    function test_removeOrder_swapAndPop_allPositions_andCloidZero() public {
        vm.startPrank(OWNER);

        // Single element with cloid == 0 verifies 1-based _cloidIndex.
        exec.v4PlaceLimit(v4Erc20Key, -323300, -323220, 10, true, 0);
        uint64[] memory ids = exec.activeOrderIds(v4Erc20Hash);
        assertEq(ids.length, 1);
        assertEq(ids[0], 0);
        exec.v4CancelLimit(v4Erc20Key, 0);
        assertEq(exec.activeOrderIds(v4Erc20Hash).length, 0);

        exec.v4PlaceLimit(v4Erc20Key, -323300, -323220, 10, true, 10);
        exec.v4PlaceLimit(v4Erc20Key, -323300, -323220, 20, true, 20);
        exec.v4PlaceLimit(v4Erc20Key, -323300, -323220, 30, true, 30);
        exec.v4PlaceLimit(v4Erc20Key, -323300, -323220, 40, true, 40);

        // Remove head (10) -> [40, 20, 30].
        exec.v4CancelLimit(v4Erc20Key, 10);
        ids = exec.activeOrderIds(v4Erc20Hash);
        assertEq(ids.length, 3);
        assertEq(ids[0], 40);
        assertEq(ids[1], 20);
        assertEq(ids[2], 30);

        // Remove middle (20) -> [40, 30].
        exec.v4CancelLimit(v4Erc20Key, 20);
        ids = exec.activeOrderIds(v4Erc20Hash);
        assertEq(ids.length, 2);
        assertEq(ids[0], 40);
        assertEq(ids[1], 30);

        // Remove tail (30) -> [40].
        exec.v4CancelLimit(v4Erc20Key, 30);
        ids = exec.activeOrderIds(v4Erc20Hash);
        assertEq(ids.length, 1);
        assertEq(ids[0], 40);

        // Reuse canceled cloid 10 cleanly.
        exec.v4PlaceLimit(v4Erc20Key, -323300, -323220, 99, true, 10);
        assertEq(exec.activeOrderIds(v4Erc20Hash).length, 2);

        exec.v4CancelLimit(v4Erc20Key, 40);
        exec.v4CancelLimit(v4Erc20Key, 10);
        assertEq(exec.activeOrderIds(v4Erc20Hash).length, 0);

        vm.stopPrank();
    }

    // -------------------------------------------------------------------------
    // Fuzz tests (1000 runs each)
    // -------------------------------------------------------------------------

    function testFuzz_v4Slot0_signExtensionAndIsolation(
        uint160 sqrtP,
        int24 tick,
        uint24 protoFee,
        uint24 lpFee,
        uint24 topPadding
    ) public {
        uint256 word = uint256(sqrtP)
            | (uint256(uint24(tick)) << 160)
            | (uint256(protoFee) << 184)
            | (uint256(lpFee) << 208)
            | (uint256(topPadding) << 232);
        pm.setRawSlot0(v4Erc20Hash, bytes32(word));

        vm.assume(tick > type(int24).min + 2 && tick < type(int24).max - 2);
        vm.prank(OWNER);
        exec.v4PlaceLimit(v4Erc20Key, tick - 2, tick, 10, true, 1);
        (,,,, bool liveOk) = exec.getOrder(v4Erc20Hash, 1);
        assertTrue(liveOk, "buy at tickUpper == tick rejected");

        vm.prank(OWNER);
        exec.v4PlaceLimit(v4Erc20Key, tick - 1, tick + 1, 10, true, 2);
        (,,,, bool liveBad) = exec.getOrder(v4Erc20Hash, 2);
        assertFalse(liveBad, "buy at tickUpper == tick + 1 accepted");
    }

    function testFuzz_isPostOnly_exactTickBoundary(
        int24 currentTick,
        int24 tickLower,
        int24 tickUpper,
        bool isBuy
    ) public {
        vm.assume(tickLower < tickUpper);
        v3Pool.setSlot0(INIT_SQRT, currentTick);
        pm.setPoolSlot0(v4Erc20Hash, INIT_SQRT, currentTick, 0x123456, 3000);

        bool expectedAccept = isBuy ? (tickUpper <= currentTick) : (tickLower > currentTick);

        vm.startPrank(OWNER);
        exec.v3PlaceLimit(address(v3Pool), tickLower, tickUpper, 10, isBuy, 1);
        exec.v4PlaceLimit(v4Erc20Key, tickLower, tickUpper, 10, isBuy, 1);
        vm.stopPrank();

        (,,,, bool v3Live) = exec.getOrder(v3Hash, 1);
        (,,,, bool v4Live) = exec.getOrder(v4Erc20Hash, 1);
        assertEq(v3Live, expectedAccept, "v3 post-only mismatch");
        assertEq(v4Live, expectedAccept, "v4 post-only mismatch");
    }

    function testFuzz_v3AndV4Swap_deltaSignParity(uint64 amtRaw, bool zeroForOne, int24 postTick) public {
        vm.assume(amtRaw > 0);
        int128 amt = int128(uint128(amtRaw));
        int128 expectedD0 = zeroForOne ? -amt : amt;
        int128 expectedD1 = zeroForOne ? amt : -amt;

        v3Pool.setCustomSwap(-int256(expectedD0), -int256(expectedD1), INIT_SQRT, postTick);
        pm.setNextSwapOverride(expectedD0, expectedD1, INIT_SQRT, postTick);

        vm.startPrank(OWNER);
        vm.recordLogs();
        uint160 limit = openLimit(zeroForOne);
        (int256 v3d0, int256 v3d1) = exec.v3Swap(address(v3Pool), zeroForOne, int256(uint256(amtRaw)), limit, 7);
        exec.v4Swap(v4Erc20Key, zeroForOne, -int256(uint256(amtRaw)), limit, 7);
        Vm.Log[] memory logs = vm.getRecordedLogs();
        vm.stopPrank();

        assertEq(v3d0, int256(expectedD0));
        assertEq(v3d1, int256(expectedD1));

        bytes32 swapTopic = keccak256("SwapExecuted(bytes32,uint64,int256,int256,uint160,int24)");
        uint256 matched = 0;
        for (uint256 i = 0; i < logs.length; i++) {
            if (logs[i].emitter == address(exec) && logs[i].topics[0] == swapTopic) {
                (int256 a0, int256 a1, uint160 sq, int24 tk) =
                    abi.decode(logs[i].data, (int256, int256, uint160, int24));
                assertEq(a0, int256(expectedD0));
                assertEq(a1, int256(expectedD1));
                assertEq(uint256(sq), uint256(INIT_SQRT));
                assertEq(int256(tk), int256(postTick));
                matched++;
            }
        }
        assertEq(matched, 2, "expected 2 SwapExecuted logs");
    }

    function testFuzz_removeOrder_swapAndPopBijection(uint8 countSeed, uint64 saltSeed) public {
        uint256 n = (uint256(countSeed) % 8) + 1;
        uint64[] memory placed = new uint64[](n);
        vm.startPrank(OWNER);
        for (uint256 i = 0; i < n; i++) {
            uint64 c = uint64(i + 1) + (saltSeed % 1000) * 10;
            placed[i] = c;
            exec.v4PlaceLimit(v4Erc20Key, -323300, -323220, 10, true, c);
        }

        bool[] memory removed = new bool[](n);
        uint256 remaining = n;
        uint256 cursor = uint256(saltSeed) % n;
        for (uint256 step = 0; step < n; step++) {
            while (removed[cursor]) {
                cursor = (cursor + 1) % n;
            }
            exec.v4CancelLimit(v4Erc20Key, placed[cursor]);
            removed[cursor] = true;
            remaining--;

            uint64[] memory ids = exec.activeOrderIds(v4Erc20Hash);
            assertEq(ids.length, remaining, "activeOrderIds length drift");
            for (uint256 j = 0; j < n; j++) {
                (,,,, bool live) = exec.getOrder(v4Erc20Hash, placed[j]);
                assertEq(live, !removed[j], "live flag drift");
            }
            cursor = (cursor + 3) % n;
        }
        vm.stopPrank();
    }

    function testFuzz_v4CancelLimit_feeClamping(int128 d0, int128 d1, int128 fd0, int128 fd1) public {
        uint256 largeSupply = uint256(1) << 130;
        token0.mint(address(pm), largeSupply);
        token1.mint(address(pm), largeSupply);
        token0.mint(address(exec), largeSupply);
        token1.mint(address(exec), largeSupply);

        vm.startPrank(OWNER);
        exec.v4PlaceLimit(v4Erc20Key, -323300, -323220, 100, true, 1);
        pm.setNextRemoveOverride(d0, d1, fd0, fd1, false);
        vm.recordLogs();
        exec.v4CancelLimit(v4Erc20Key, 1);
        Vm.Log[] memory logs = vm.getRecordedLogs();
        vm.stopPrank();

        uint256 total0 = d0 > 0 ? uint256(uint128(d0)) : 0;
        uint256 total1 = d1 > 0 ? uint256(uint128(d1)) : 0;
        uint256 expectedF0 = fd0 > 0 ? uint256(uint128(fd0)) : 0;
        uint256 expectedF1 = fd1 > 0 ? uint256(uint128(fd1)) : 0;
        if (expectedF0 > total0) expectedF0 = total0;
        if (expectedF1 > total1) expectedF1 = total1;

        bytes32 cancelTopic = keccak256("LimitCanceled(bytes32,uint64,uint256,uint256,uint256,uint256)");
        uint256 matched = 0;
        for (uint256 i = 0; i < logs.length; i++) {
            if (logs[i].emitter == address(exec) && logs[i].topics[0] == cancelTopic) {
                (uint256 a0, uint256 a1, uint256 f0, uint256 f1) =
                    abi.decode(logs[i].data, (uint256, uint256, uint256, uint256));
                assertEq(f0, expectedF0, "clamped fee0 mismatch");
                assertEq(f1, expectedF1, "clamped fee1 mismatch");
                assertEq(a0 + f0, total0, "principal0 + fee0 != total0");
                assertEq(a1 + f1, total1, "principal1 + fee1 != total1");
                matched++;
            }
        }
        assertEq(matched, 1, "expected 1 LimitCanceled log");
    }
}

/// Pool that tries to trigger a spoofed callback from a third-party address mid-swap.
contract ReentrantThirdPartyPool {
    address public immutable token0;
    address public immutable token1;
    MonteClmmExecutor public immutable exec;
    SpoofCaller internal immutable spoofer;
    bool public spoofedSwapCallbackSucceeded;
    bool public spoofedMintCallbackSucceeded;

    constructor(address _t0, address _t1, MonteClmmExecutor _exec) {
        token0 = _t0;
        token1 = _t1;
        exec = _exec;
        spoofer = new SpoofCaller();
    }

    function slot0() external pure returns (uint160, int24, uint16, uint16, uint16, uint8, bool) {
        return (79228162514264337593543950336, 0, 0, 1, 1, 0, true);
    }

    function swap(address, bool, int256, uint160, bytes calldata data)
        external
        returns (int256, int256)
    {
        spoofedSwapCallbackSucceeded = spoofer.trySwapCallback(exec, data);
        spoofedMintCallbackSucceeded = spoofer.tryMintCallback(exec, data);
        exec.uniswapV3SwapCallback(10, -10, data);
        return (10, -10);
    }
}

contract SpoofCaller {
    function trySwapCallback(MonteClmmExecutor exec, bytes calldata data) external returns (bool ok) {
        (ok,) = address(exec).call(
            abi.encodeCall(MonteClmmExecutor.uniswapV3SwapCallback, (10, 0, data))
        );
    }

    function tryMintCallback(MonteClmmExecutor exec, bytes calldata data) external returns (bool ok) {
        (ok,) = address(exec).call(
            abi.encodeCall(MonteClmmExecutor.uniswapV3MintCallback, (10, 0, data))
        );
    }
}
