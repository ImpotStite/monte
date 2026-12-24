// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

import {MonteClmmExecutor} from "../MonteClmmExecutor.sol";
import {TestBase} from "./TestBase.sol";
import {MockERC20, MockV3Pool, MockV4PoolManager} from "./Mocks.sol";

contract ClmmInvariantHandler is TestBase {
    address public constant OWNER = address(0xA11CE);
    address public constant WITHDRAW_TO = address(0xCAFE);
    uint160 internal constant INIT_SQRT = 79228162514264337593543950336;

    MockERC20 public immutable token0;
    MockERC20 public immutable token1;
    MockV3Pool public immutable v3Pool;
    MockV4PoolManager public immutable pm;
    MonteClmmExecutor public immutable exec;

    MonteClmmExecutor.PoolKey public v4Erc20Key;
    MonteClmmExecutor.PoolKey public v4NativeKey;
    bytes32 public immutable v3Hash;
    bytes32 public immutable v4Erc20Hash;
    bytes32 public immutable v4NativeHash;

    uint64 public nextCloid = 1;

    mapping(bytes32 => uint64[]) internal _ghostIssued;
    mapping(bytes32 => mapping(uint64 => bool)) public ghostLive;
    mapping(bytes32 => mapping(bytes32 => bool)) public ghostV3RangeOccupied;
    mapping(bytes32 => mapping(uint64 => bytes32)) public ghostV3RangeOf;
    mapping(bytes32 => uint256) public ghostLiveCount;

    uint256 public ghostPostOnlyChecks;
    uint256 public ghostPostOnlyViolations;

    constructor(
        MockERC20 _token0,
        MockERC20 _token1,
        MockV3Pool _v3Pool,
        MockV4PoolManager _pm,
        MonteClmmExecutor _exec,
        MonteClmmExecutor.PoolKey memory _v4Erc20Key,
        MonteClmmExecutor.PoolKey memory _v4NativeKey
    ) {
        token0 = _token0;
        token1 = _token1;
        v3Pool = _v3Pool;
        pm = _pm;
        exec = _exec;
        v4Erc20Key = _v4Erc20Key;
        v4NativeKey = _v4NativeKey;
        v3Hash = _exec.v3PoolKeyHash(address(_v3Pool));
        v4Erc20Hash = _exec.v4PoolKeyHash(_v4Erc20Key);
        v4NativeHash = _exec.v4PoolKeyHash(_v4NativeKey);
    }

    function ghostIssued(bytes32 poolHash) external view returns (uint64[] memory) {
        return _ghostIssued[poolHash];
    }

    function _boundTickOffset(uint8 raw) private pure returns (int24) {
        return (int24(int256(uint256(raw) % 21)) - 10) * 10;
    }

    function _boundLiq(uint64 raw) private pure returns (uint128) {
        return uint128((uint256(raw) % 1e9) + 1);
    }

    function act_v3Swap(bool zeroForOne, uint32 amtSeed) external {
        uint256 amt = (uint256(amtSeed) % 1e7) + 1;
        vm.prank(OWNER);
        exec.v3Swap(address(v3Pool), zeroForOne, int256(amt), 0, nextCloid++);
    }

    function act_v3PlaceLimit(uint8 offSeed, uint64 liqSeed, bool isBuy) external {
        (, int24 cur,,,,,) = v3Pool.slot0();
        int24 baseTick = (cur / 10) * 10 + _boundTickOffset(offSeed);
        int24 tickLower = baseTick;
        int24 tickUpper = baseTick + 20;
        bytes32 rk = keccak256(abi.encode(tickLower, tickUpper));
        if (ghostV3RangeOccupied[v3Hash][rk]) return;

        uint128 liq = _boundLiq(liqSeed);
        uint64 cloid = nextCloid++;
        bool shouldAccept = isBuy ? (tickUpper <= cur) : (tickLower > cur);

        vm.prank(OWNER);
        exec.v3PlaceLimit(address(v3Pool), tickLower, tickUpper, liq, isBuy, cloid);

        (,,,, bool live) = exec.getOrder(v3Hash, cloid);
        ghostPostOnlyChecks++;
        if (live != shouldAccept) ghostPostOnlyViolations++;

        if (live) {
            _ghostIssued[v3Hash].push(cloid);
            ghostLive[v3Hash][cloid] = true;
            ghostV3RangeOccupied[v3Hash][rk] = true;
            ghostV3RangeOf[v3Hash][cloid] = rk;
            ghostLiveCount[v3Hash]++;
        }
    }

    function act_v3CancelLimit(uint8 idxSeed) external {
        uint64[] memory ids = exec.activeOrderIds(v3Hash);
        if (ids.length == 0) {
            vm.prank(OWNER);
            exec.v3CancelLimit(address(v3Pool), nextCloid + 1000);
            return;
        }
        uint64 cloid = ids[uint256(idxSeed) % ids.length];
        vm.prank(OWNER);
        exec.v3CancelLimit(address(v3Pool), cloid);
        _ghostClearV3(cloid);
    }

    function act_v3ReplaceLimit(uint8 idxSeed, uint8 offSeed, uint64 liqSeed, bool isBuy) external {
        uint64[] memory ids = exec.activeOrderIds(v3Hash);
        if (ids.length == 0) return;

        uint64 oldCloid = ids[uint256(idxSeed) % ids.length];
        (, int24 cur,,,,,) = v3Pool.slot0();
        int24 baseTick = (cur / 10) * 10 + _boundTickOffset(offSeed);
        int24 tickLower = baseTick;
        int24 tickUpper = baseTick + 20;
        bytes32 newRk = keccak256(abi.encode(tickLower, tickUpper));
        bytes32 oldRk = ghostV3RangeOf[v3Hash][oldCloid];
        if (newRk != oldRk && ghostV3RangeOccupied[v3Hash][newRk]) return;

        uint128 liq = _boundLiq(liqSeed);
        uint64 newCloid = nextCloid++;
        bool shouldAccept = isBuy ? (tickUpper <= cur) : (tickLower > cur);

        vm.prank(OWNER);
        exec.v3ReplaceLimit(address(v3Pool), oldCloid, newCloid, tickLower, tickUpper, liq, isBuy);

        (,,,, bool newLive) = exec.getOrder(v3Hash, newCloid);
        (,,,, bool oldLive) = exec.getOrder(v3Hash, oldCloid);
        ghostPostOnlyChecks++;
        if (newLive != shouldAccept || oldLive == shouldAccept) ghostPostOnlyViolations++;

        if (newLive) {
            _ghostClearV3(oldCloid);
            _ghostIssued[v3Hash].push(newCloid);
            ghostLive[v3Hash][newCloid] = true;
            ghostV3RangeOccupied[v3Hash][newRk] = true;
            ghostV3RangeOf[v3Hash][newCloid] = newRk;
            ghostLiveCount[v3Hash]++;
        }
    }

    function act_v3CancelAll() external {
        uint64[] memory ids = exec.activeOrderIds(v3Hash);
        vm.prank(OWNER);
        exec.v3CancelAll(address(v3Pool));
        for (uint256 i = 0; i < ids.length; i++) {
            _ghostClearV3(ids[i]);
        }
    }

    function act_v4Swap(bool useNative, bool zeroForOne, uint32 amtSeed) external {
        uint256 amt = (uint256(amtSeed) % 1e7) + 1;
        MonteClmmExecutor.PoolKey memory key = useNative ? v4NativeKey : v4Erc20Key;
        vm.prank(OWNER);
        exec.v4Swap(key, zeroForOne, -int256(amt), 0, nextCloid++);
    }

    function act_v4PlaceLimit(bool useNative, uint8 offSeed, uint64 liqSeed, bool isBuy) external {
        MonteClmmExecutor.PoolKey memory key = useNative ? v4NativeKey : v4Erc20Key;
        bytes32 ph = useNative ? v4NativeHash : v4Erc20Hash;
        int24 cur = _v4Tick(ph);
        int24 baseTick = (cur / 10) * 10 + _boundTickOffset(offSeed);
        int24 tickLower = baseTick;
        int24 tickUpper = baseTick + 20;
        uint128 liq = _boundLiq(liqSeed);
        uint64 cloid = nextCloid++;
        bool shouldAccept = isBuy ? (tickUpper <= cur) : (tickLower > cur);

        vm.prank(OWNER);
        exec.v4PlaceLimit(key, tickLower, tickUpper, liq, isBuy, cloid);

        (,,,, bool live) = exec.getOrder(ph, cloid);
        ghostPostOnlyChecks++;
        if (live != shouldAccept) ghostPostOnlyViolations++;

        if (live) {
            _ghostIssued[ph].push(cloid);
            ghostLive[ph][cloid] = true;
            ghostLiveCount[ph]++;
        }
    }

    function act_v4CancelLimit(bool useNative, uint8 idxSeed) external {
        MonteClmmExecutor.PoolKey memory key = useNative ? v4NativeKey : v4Erc20Key;
        bytes32 ph = useNative ? v4NativeHash : v4Erc20Hash;
        uint64[] memory ids = exec.activeOrderIds(ph);
        if (ids.length == 0) {
            vm.prank(OWNER);
            exec.v4CancelLimit(key, nextCloid + 1000);
            return;
        }
        uint64 cloid = ids[uint256(idxSeed) % ids.length];
        vm.prank(OWNER);
        exec.v4CancelLimit(key, cloid);
        ghostLive[ph][cloid] = false;
        ghostLiveCount[ph]--;
    }

    function act_v4ReplaceLimit(
        bool useNative,
        uint8 idxSeed,
        uint8 offSeed,
        uint64 liqSeed,
        bool isBuy
    ) external {
        MonteClmmExecutor.PoolKey memory key = useNative ? v4NativeKey : v4Erc20Key;
        bytes32 ph = useNative ? v4NativeHash : v4Erc20Hash;
        uint64[] memory ids = exec.activeOrderIds(ph);
        if (ids.length == 0) return;

        uint64 oldCloid = ids[uint256(idxSeed) % ids.length];
        int24 cur = _v4Tick(ph);
        int24 baseTick = (cur / 10) * 10 + _boundTickOffset(offSeed);
        int24 tickLower = baseTick;
        int24 tickUpper = baseTick + 20;
        uint128 liq = _boundLiq(liqSeed);
        uint64 newCloid = nextCloid++;
        bool shouldAccept = isBuy ? (tickUpper <= cur) : (tickLower > cur);

        vm.prank(OWNER);
        exec.v4ReplaceLimit(key, oldCloid, newCloid, tickLower, tickUpper, liq, isBuy);

        (,,,, bool newLive) = exec.getOrder(ph, newCloid);
        (,,,, bool oldLive) = exec.getOrder(ph, oldCloid);
        ghostPostOnlyChecks++;
        if (newLive != shouldAccept || oldLive == shouldAccept) ghostPostOnlyViolations++;

        if (newLive) {
            ghostLive[ph][oldCloid] = false;
            _ghostIssued[ph].push(newCloid);
            ghostLive[ph][newCloid] = true;
        }
    }

    function act_v4CancelAll(bool useNative) external {
        MonteClmmExecutor.PoolKey memory key = useNative ? v4NativeKey : v4Erc20Key;
        bytes32 ph = useNative ? v4NativeHash : v4Erc20Hash;
        uint64[] memory ids = exec.activeOrderIds(ph);
        vm.prank(OWNER);
        exec.v4CancelAll(key);
        for (uint256 i = 0; i < ids.length; i++) {
            ghostLive[ph][ids[i]] = false;
            ghostLiveCount[ph]--;
        }
    }

    function act_shiftMarketTicks(int8 deltaStep) external {
        int24 shift = int24(deltaStep) * 2;
        (, int24 v3Tick,,,,,) = v3Pool.slot0();
        v3Pool.setSlot0(INIT_SQRT, _clampTick(v3Tick + shift));

        int24 eTick = _v4Tick(v4Erc20Hash);
        pm.setPoolSlot0(v4Erc20Hash, INIT_SQRT, _clampTick(eTick + shift), 0x1234, 500);

        int24 nTick = _v4Tick(v4NativeHash);
        pm.setPoolSlot0(v4NativeHash, INIT_SQRT, _clampTick(nTick - shift), 0x5678, 3000);
    }

    function act_withdraw(uint8 assetSel, uint32 amtSeed) external {
        uint256 sel = uint256(assetSel) % 3;
        uint256 amt = (uint256(amtSeed) % 1e6) + 1;
        if (sel == 0) {
            if (address(exec).balance < amt) return;
            vm.prank(OWNER);
            exec.withdraw(address(0), amt, WITHDRAW_TO);
        } else if (sel == 1) {
            if (token0.balanceOf(address(exec)) < amt) return;
            vm.prank(OWNER);
            exec.withdraw(address(token0), amt, WITHDRAW_TO);
        } else {
            if (token1.balanceOf(address(exec)) < amt) return;
            vm.prank(OWNER);
            exec.withdraw(address(token1), amt, WITHDRAW_TO);
        }
    }

    function _ghostClearV3(uint64 cloid) private {
        ghostLive[v3Hash][cloid] = false;
        bytes32 rk = ghostV3RangeOf[v3Hash][cloid];
        ghostV3RangeOccupied[v3Hash][rk] = false;
        delete ghostV3RangeOf[v3Hash][cloid];
        ghostLiveCount[v3Hash]--;
    }

    function _v4Tick(bytes32 ph) private view returns (int24 tick) {
        bytes32 word = pm.extsload(pm.poolSlot0StorageSlot(ph));
        assembly {
            tick := signextend(2, shr(160, word))
        }
    }

    function _clampTick(int24 t) private pure returns (int24) {
        if (t < -500000) return -500000;
        if (t > 500000) return 500000;
        return t;
    }
}

contract MonteClmmExecutorInvariantTest is TestBase {
    uint160 internal constant INIT_SQRT = 79228162514264337593543950336;

    MockERC20 internal token0;
    MockERC20 internal token1;
    MockV3Pool internal v3Pool;
    MockV4PoolManager internal pm;
    MonteClmmExecutor internal exec;
    ClmmInvariantHandler internal handler;

    uint256 internal initialToken0Total;
    uint256 internal initialToken1Total;
    uint256 internal initialNativeTotal;

    function setUp() public {
        token0 = new MockERC20("WMON", 18);
        token1 = new MockERC20("USDC", 6);
        v3Pool = new MockV3Pool(address(token0), address(token1), INIT_SQRT, -323210);
        pm = new MockV4PoolManager();
        exec = new MonteClmmExecutor(address(0xA11CE), address(pm));

        MonteClmmExecutor.PoolKey memory v4Erc20Key = MonteClmmExecutor.PoolKey({
            currency0: address(token0),
            currency1: address(token1),
            fee: 500,
            tickSpacing: 10,
            hooks: address(0)
        });
        MonteClmmExecutor.PoolKey memory v4NativeKey = MonteClmmExecutor.PoolKey({
            currency0: address(0),
            currency1: address(token1),
            fee: 500,
            tickSpacing: 10,
            hooks: address(0)
        });

        pm.setPoolSlot0(exec.v4PoolKeyHash(v4Erc20Key), INIT_SQRT, -323210, 0x1234, 500);
        pm.setPoolSlot0(exec.v4PoolKeyHash(v4NativeKey), INIT_SQRT, 420, 0x5678, 3000);

        token0.mint(address(exec), 1e24);
        token1.mint(address(exec), 1e24);
        token0.mint(address(v3Pool), 1e24);
        token1.mint(address(v3Pool), 1e24);
        token0.mint(address(pm), 1e24);
        token1.mint(address(pm), 1e24);
        vm.deal(address(exec), 500 ether);
        vm.deal(address(pm), 500 ether);
        vm.deal(address(0xCAFE), 0);

        initialToken0Total = token0.totalSupply();
        initialToken1Total = token1.totalSupply();
        initialNativeTotal = address(exec).balance + address(pm).balance;

        handler = new ClmmInvariantHandler(token0, token1, v3Pool, pm, exec, v4Erc20Key, v4NativeKey);
    }

    struct FuzzSelector {
        address addr;
        bytes4[] selectors;
    }

    function targetSelectors() public view returns (FuzzSelector[] memory targeted) {
        bytes4[] memory sels = new bytes4[](12);
        sels[0] = ClmmInvariantHandler.act_v3Swap.selector;
        sels[1] = ClmmInvariantHandler.act_v3PlaceLimit.selector;
        sels[2] = ClmmInvariantHandler.act_v3CancelLimit.selector;
        sels[3] = ClmmInvariantHandler.act_v3ReplaceLimit.selector;
        sels[4] = ClmmInvariantHandler.act_v3CancelAll.selector;
        sels[5] = ClmmInvariantHandler.act_v4Swap.selector;
        sels[6] = ClmmInvariantHandler.act_v4PlaceLimit.selector;
        sels[7] = ClmmInvariantHandler.act_v4CancelLimit.selector;
        sels[8] = ClmmInvariantHandler.act_v4ReplaceLimit.selector;
        sels[9] = ClmmInvariantHandler.act_v4CancelAll.selector;
        sels[10] = ClmmInvariantHandler.act_shiftMarketTicks.selector;
        sels[11] = ClmmInvariantHandler.act_withdraw.selector;
        targeted = new FuzzSelector[](1);
        targeted[0] = FuzzSelector({addr: address(handler), selectors: sels});
    }

    function targetContracts() public view returns (address[] memory targets) {
        targets = new address[](1);
        targets[0] = address(handler);
    }

    function invariant_orderBookkeepingBijection() public view {
        _checkPoolBijection(handler.v3Hash());
        _checkPoolBijection(handler.v4Erc20Hash());
        _checkPoolBijection(handler.v4NativeHash());
    }

    function invariant_v3RangeOccupancyUniqueness() public view {
        bytes32 v3Hash = handler.v3Hash();
        uint64[] memory ids = exec.activeOrderIds(v3Hash);
        for (uint256 i = 0; i < ids.length; i++) {
            (int24 tl, int24 tu, uint128 liq,, bool live) = exec.getOrder(v3Hash, ids[i]);
            assertTrue(live, "v3 active order not live");
            assertTrue(tl < tu && liq > 0, "v3 active order invalid params");
            bytes32 rk = keccak256(abi.encode(tl, tu));
            assertTrue(handler.ghostV3RangeOccupied(v3Hash, rk), "ghost range flag missing");
            assertEq(handler.ghostV3RangeOf(v3Hash, ids[i]), rk, "ghost range mapping mismatch");
            for (uint256 j = i + 1; j < ids.length; j++) {
                (int24 tl2, int24 tu2,,,) = exec.getOrder(v3Hash, ids[j]);
                assertFalse(tl == tl2 && tu == tu2, "duplicate live v3 tick range");
            }
        }
    }

    function invariant_custodyConservation() public view {
        uint256 sumT0 = token0.balanceOf(address(exec))
            + token0.balanceOf(address(v3Pool))
            + token0.balanceOf(address(pm))
            + token0.balanceOf(handler.WITHDRAW_TO());
        uint256 sumT1 = token1.balanceOf(address(exec))
            + token1.balanceOf(address(v3Pool))
            + token1.balanceOf(address(pm))
            + token1.balanceOf(handler.WITHDRAW_TO());
        uint256 sumNative = address(exec).balance
            + address(pm).balance
            + handler.WITHDRAW_TO().balance;

        assertEq(sumT0, initialToken0Total, "token0 conservation violated");
        assertEq(sumT1, initialToken1Total, "token1 conservation violated");
        assertEq(sumNative, initialNativeTotal, "native MON conservation violated");
    }

    function invariant_v4PoolManagerZeroDeltasAndUnlocked() public view {
        assertFalse(pm.unlocked(), "pool manager left unlocked");
        assertEq(pm.touchedCount(), 0, "pool manager touched currencies leaked");
        assertEq(pm.currencyDelta(address(token0)), 0, "token0 delta unsettled");
        assertEq(pm.currencyDelta(address(token1)), 0, "token1 delta unsettled");
        assertEq(pm.currencyDelta(address(0)), 0, "native delta unsettled");
    }

    function invariant_postOnlyBoundaryConsistent() public view {
        assertEq(handler.ghostPostOnlyViolations(), 0, "post-only tick boundary violation");
    }

    function _checkPoolBijection(bytes32 poolHash) private view {
        uint64[] memory ids = exec.activeOrderIds(poolHash);
        assertEq(ids.length, handler.ghostLiveCount(poolHash), "activeOrderIds length != ghostLiveCount");

        for (uint256 i = 0; i < ids.length; i++) {
            uint64 cid = ids[i];
            (,,,, bool live) = exec.getOrder(poolHash, cid);
            assertTrue(live, "activeOrderIds contains non-live cloid");
            assertTrue(handler.ghostLive(poolHash, cid), "activeOrderIds missing from ghostLive");
            for (uint256 j = i + 1; j < ids.length; j++) {
                assertFalse(cid == ids[j], "duplicate cloid in activeOrderIds");
            }
        }

        uint64[] memory issued = handler.ghostIssued(poolHash);
        for (uint256 i = 0; i < issued.length; i++) {
            uint64 cid = issued[i];
            (,,,, bool live) = exec.getOrder(poolHash, cid);
            assertEq(live, handler.ghostLive(poolHash, cid), "order live flag != ghostLive");
        }
    }
}
