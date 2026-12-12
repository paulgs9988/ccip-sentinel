//go:build e2e

package sim_test

import (
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	localsim "github.com/paulgs9988/ccip-sentinel/internal/sim"
)

func TestHarnessScenarios(t *testing.T) {
	a := startNode(t, 31337, 11)
	b := startNode(t, 31338, 22)
	deploymentA, err := a.client.Deploy(t.Context(), localsim.LocalASelector, localsim.LocalBSelector)
	requireNoError(t, err)
	deploymentB, err := b.client.Deploy(t.Context(), localsim.LocalBSelector, localsim.LocalASelector)
	requireNoError(t, err)
	if deploymentA.Router.Hex() != localsim.RouterAddress || deploymentB.Router.Hex() != localsim.RouterAddress {
		t.Fatalf("Router addresses = %s, %s", deploymentA.Router, deploymentB.Router)
	}

	t.Run("discovery views", func(t *testing.T) {
		assertDiscovery(t, a.client, deploymentA)
		assertDiscovery(t, b.client, deploymentB)
	})

	t.Run("sends executions failures and retry", func(t *testing.T) {
		sent20, err := a.client.Send20(t.Context(), deploymentA, localsim.SendOptions{Payload: []byte("twenty success")})
		requireNoError(t, err)
		executed20, err := b.client.Execute20(t.Context(), deploymentB, sent20, false)
		requireNoError(t, err)
		if executed20.MessageID != sent20.MessageID || executed20.SequenceNumber != sent20.SequenceNumber {
			t.Fatal("2.0 execution does not identify its send")
		}
		state, err := b.client.ExecutionState20(t.Context(), deploymentB, sent20.MessageID, "latest")
		requireNoError(t, err)
		if state != 2 {
			t.Fatalf("2.0 success state = %d", state)
		}

		failed20, err := a.client.Send20(t.Context(), deploymentA, localsim.SendOptions{Payload: []byte("twenty failure")})
		requireNoError(t, err)
		_, err = b.client.Execute20(t.Context(), deploymentB, failed20, true)
		requireNoError(t, err)
		state, err = b.client.ExecutionState20(t.Context(), deploymentB, failed20.MessageID, "latest")
		requireNoError(t, err)
		if state != 3 {
			t.Fatalf("2.0 failure state = %d", state)
		}
		_, err = b.client.Retry20(t.Context(), deploymentB, failed20)
		requireNoError(t, err)
		state, err = b.client.ExecutionState20(t.Context(), deploymentB, failed20.MessageID, "latest")
		requireNoError(t, err)
		if state != 2 {
			t.Fatalf("2.0 retry state = %d", state)
		}

		sent16, err := a.client.Send16(t.Context(), deploymentA, localsim.SendOptions{Payload: []byte("sixteen success")})
		requireNoError(t, err)
		committed16, err := b.client.CommitRange(t.Context(), deploymentB, sent16, sent16.SequenceNumber)
		requireNoError(t, err)
		committedAt, err := b.client.CommitTimestamp(t.Context(), deploymentB, localsim.LocalASelector, committed16.Root, "latest")
		requireNoError(t, err)
		if committedAt == 0 {
			t.Fatal("1.6 root is not visible")
		}
		_, err = b.client.Execute16(t.Context(), deploymentB, sent16, false)
		requireNoError(t, err)
		state, err = b.client.ExecutionState16(t.Context(), deploymentB, localsim.LocalASelector, sent16.SequenceNumber, "latest")
		requireNoError(t, err)
		if state != 2 {
			t.Fatalf("1.6 success state = %d", state)
		}

		failed16, err := a.client.Send16(t.Context(), deploymentA, localsim.SendOptions{Payload: []byte("sixteen failure")})
		requireNoError(t, err)
		_, err = b.client.CommitRange(t.Context(), deploymentB, failed16, failed16.SequenceNumber)
		requireNoError(t, err)
		_, err = b.client.Execute16(t.Context(), deploymentB, failed16, true)
		requireNoError(t, err)
		state, err = b.client.ExecutionState16(t.Context(), deploymentB, localsim.LocalASelector, failed16.SequenceNumber, "latest")
		requireNoError(t, err)
		if state != 3 {
			t.Fatalf("1.6 failure state = %d", state)
		}
		_, err = b.client.Retry16(t.Context(), deploymentB, failed16)
		requireNoError(t, err)
		state, err = b.client.ExecutionState16(t.Context(), deploymentB, localsim.LocalASelector, failed16.SequenceNumber, "latest")
		requireNoError(t, err)
		if state != 2 {
			t.Fatalf("1.6 retry state = %d", state)
		}

		_, err = a.client.LeaveUnexecuted20(t.Context(), deploymentA, localsim.SendOptions{})
		requireNoError(t, err)
		unexecuted16, err := a.client.LeaveUnexecuted16(t.Context(), deploymentA, localsim.SendOptions{})
		requireNoError(t, err)
		next16, err := a.client.LeaveUnexecuted16(t.Context(), deploymentA, localsim.SendOptions{})
		requireNoError(t, err)
		roots, err := b.client.CommitRanges(t.Context(), deploymentB, []localsim.ActionResult{unexecuted16, next16})
		requireNoError(t, err)
		if len(roots) != 2 || roots[0].TransactionHash != roots[1].TransactionHash || roots[0].LogIndex != roots[1].LogIndex {
			t.Fatalf("multi-root report = %#v", roots)
		}
	})

	t.Run("status controls", func(t *testing.T) {
		assertStatusControls(t, a.client, deploymentA)
	})

	t.Run("mining and time", func(t *testing.T) {
		before, err := a.client.Block(t.Context(), "latest")
		requireNoError(t, err)
		requireNoError(t, a.client.MineBlocks(t.Context(), 2))
		requireNoError(t, a.client.MoveTime(t.Context(), 5*time.Second))
		after, err := a.client.Block(t.Context(), "latest")
		requireNoError(t, err)
		if after.Number != before.Number+3 {
			t.Fatalf("head moved from %d to %d", before.Number, after.Number)
		}
	})

	t.Run("reorganization", func(t *testing.T) {
		assertReorganizations(t, a.client, deploymentA)
	})
}

func assertDiscovery(t *testing.T, client *localsim.Client, deployment localsim.Deployment) {
	t.Helper()
	latest, err := client.Block(t.Context(), "latest")
	requireNoError(t, err)
	block := blockTag(latest.Number)
	routerVersion, err := ccip.DecodeTypeAndVersionReturn(call(t.Context(), t, client, deployment.Router, ccip.TypeAndVersionCall(), block))
	requireNoError(t, err)
	if routerVersion != "Router 1.2.0" {
		t.Fatalf("Router version = %q", routerVersion)
	}
	onRamp, err := ccip.DecodeGetOnRampReturn(call(t.Context(), t, client, deployment.Router, ccip.GetOnRampCall(deployment.RemoteSelector), block))
	requireNoError(t, err)
	if onRamp != deployment.OnRamp20 {
		t.Fatalf("getOnRamp = %s", onRamp)
	}
	offRamps, err := ccip.DecodeGetOffRampsReturn(call(t.Context(), t, client, deployment.Router, ccip.GetOffRampsCall(), block))
	requireNoError(t, err)
	if len(offRamps) != 2 {
		t.Fatalf("OffRamps = %v", offRamps)
	}
	for _, ramp := range []struct {
		address core.Address
		role    ccip.ContractRole
		family  core.MessageVersion
	}{{deployment.OnRamp20, ccip.RoleOnRamp, core.Version20}, {deployment.OffRamp20, ccip.RoleOffRamp, core.Version20}, {deployment.OnRamp16, ccip.RoleOnRamp, core.Version16}, {deployment.OffRamp16, ccip.RoleOffRamp, core.Version16}} {
		classified := ccip.ClassifyTypeAndVersion(call(t.Context(), t, client, ramp.address, ccip.TypeAndVersionCall(), block), ramp.role)
		if !classified.Supported || classified.Family != ramp.family {
			t.Fatalf("ramp %s classification = %#v", ramp.address, classified)
		}
		static, err := ccip.DecodeStaticConfigReturn(call(t.Context(), t, client, ramp.address, ccip.GetStaticConfigCall(), block), ramp.family, ramp.role)
		requireNoError(t, err)
		if static.ChainSelector != deployment.ChainSelector || static.RMNRemote != deployment.RampRMN {
			t.Fatalf("ramp %s static config = %#v", ramp.address, static)
		}
	}
	dynamic20, err := ccip.DecodeOnRampDynamicConfigReturn(call(t.Context(), t, client, deployment.OnRamp20, ccip.GetDynamicConfigCall(), block), core.Version20)
	requireNoError(t, err)
	if dynamic20.FeeQuoter != deployment.FeeQuoter20 {
		t.Fatalf("2.0 FeeQuoter = %s", dynamic20.FeeQuoter)
	}
	dynamic16, err := ccip.DecodeOnRampDynamicConfigReturn(call(t.Context(), t, client, deployment.OnRamp16, ccip.GetDynamicConfigCall(), block), core.Version16)
	requireNoError(t, err)
	if dynamic16.FeeQuoter != deployment.FeeQuoter16 {
		t.Fatalf("1.6 FeeQuoter = %s", dynamic16.FeeQuoter)
	}
	for address, family := range map[core.Address]core.MessageVersion{deployment.FeeQuoter20: core.Version20, deployment.FeeQuoter16: core.Version16} {
		classified := ccip.ClassifyFeeQuoterTypeAndVersion(call(t.Context(), t, client, address, ccip.TypeAndVersionCall(), block), family)
		if !classified.Supported {
			t.Fatalf("FeeQuoter %s classification = %#v", address, classified)
		}
	}
	arm, err := ccip.DecodeGetArmProxyReturn(call(t.Context(), t, client, deployment.Router, ccip.GetArmProxyCall(), block))
	requireNoError(t, err)
	if arm != deployment.RouterRMN {
		t.Fatalf("ARM proxy = %s", arm)
	}
}

func assertStatusControls(t *testing.T, client *localsim.Client, deployment localsim.Deployment) {
	t.Helper()
	for _, source := range []localsim.CurseSource{localsim.CurseRampRMN, localsim.CurseRouterRMN} {
		address := deployment.RampRMN
		if source == localsim.CurseRouterRMN {
			address = deployment.RouterRMN
		}
		for _, global := range []bool{false, true} {
			_, err := client.SetCurse(t.Context(), deployment, source, deployment.RemoteSelector, global, true)
			requireNoError(t, err)
			query := ccip.IsCursedSubjectCall(deployment.RemoteSelector)
			if global {
				query = ccip.IsCursedGlobalCall()
			}
			cursed, err := ccip.DecodeIsCursedReturn(call(t.Context(), t, client, address, query, "latest"))
			requireNoError(t, err)
			if !cursed {
				t.Fatalf("%s global=%v was not cursed", source, global)
			}
			_, err = client.SetCurse(t.Context(), deployment, source, deployment.RemoteSelector, global, false)
			requireNoError(t, err)
			cursed, err = ccip.DecodeIsCursedReturn(call(t.Context(), t, client, address, query, "latest"))
			requireNoError(t, err)
			if cursed {
				t.Fatalf("%s global=%v curse was not lifted", source, global)
			}
		}
	}

	for _, gate := range []localsim.LaneGate{localsim.GateOnRamp20, localsim.GateOnRamp16, localsim.GateOffRamp20, localsim.GateOffRamp16, localsim.GateFeeQuoter20, localsim.GateFeeQuoter16} {
		_, err := client.SetLaneEnabled(t.Context(), deployment, gate, deployment.RemoteSelector, false)
		requireNoError(t, err)
		if laneEnabled(t, client, deployment, gate) {
			t.Fatalf("gate %s remained enabled", gate)
		}
		_, err = client.SetLaneEnabled(t.Context(), deployment, gate, deployment.RemoteSelector, true)
		requireNoError(t, err)
		if !laneEnabled(t, client, deployment, gate) {
			t.Fatalf("gate %s remained disabled", gate)
		}
	}

	_, err := client.SetRampSupported(t.Context(), deployment.OnRamp20, "OnRamp", false)
	requireNoError(t, err)
	classification := ccip.ClassifyTypeAndVersion(call(t.Context(), t, client, deployment.OnRamp20, ccip.TypeAndVersionCall(), "latest"), ccip.RoleOnRamp)
	if classification.Supported {
		t.Fatal("unsupported ramp remained supported")
	}
	_, err = client.SetRampSupported(t.Context(), deployment.OnRamp20, "OnRamp", true)
	requireNoError(t, err)
	_, err = client.SetFeeQuoterSupported(t.Context(), deployment.FeeQuoter20, core.Version20, false)
	requireNoError(t, err)
	classification = ccip.ClassifyFeeQuoterTypeAndVersion(call(t.Context(), t, client, deployment.FeeQuoter20, ccip.TypeAndVersionCall(), "latest"), core.Version20)
	if classification.Supported {
		t.Fatal("unsupported FeeQuoter remained supported")
	}
	_, err = client.SetFeeQuoterSupported(t.Context(), deployment.FeeQuoter20, core.Version20, true)
	requireNoError(t, err)
}

func laneEnabled(t *testing.T, client *localsim.Client, deployment localsim.Deployment, gate localsim.LaneGate) bool {
	t.Helper()
	switch gate {
	case localsim.GateOnRamp20:
		router, err := ccip.DecodeOnRampDestChainConfigReturn(call(t.Context(), t, client, deployment.OnRamp20, ccip.GetDestChainConfigCall(deployment.RemoteSelector), "latest"), core.Version20)
		requireNoError(t, err)
		return !router.IsZero()
	case localsim.GateOnRamp16:
		router, err := ccip.DecodeOnRampDestChainConfigReturn(call(t.Context(), t, client, deployment.OnRamp16, ccip.GetDestChainConfigCall(deployment.RemoteSelector), "latest"), core.Version16)
		requireNoError(t, err)
		return !router.IsZero()
	case localsim.GateOffRamp20:
		config, err := ccip.DecodeOffRampSourceChainConfigReturn(call(t.Context(), t, client, deployment.OffRamp20, ccip.GetSourceChainConfigCall(deployment.RemoteSelector), "latest"), core.Version20)
		requireNoError(t, err)
		return config.Enabled && len(config.OnRamps) != 0
	case localsim.GateOffRamp16:
		config, err := ccip.DecodeOffRampSourceChainConfigReturn(call(t.Context(), t, client, deployment.OffRamp16, ccip.GetSourceChainConfigCall(deployment.RemoteSelector), "latest"), core.Version16)
		requireNoError(t, err)
		return config.Enabled
	case localsim.GateFeeQuoter20:
		enabled, err := ccip.DecodeFeeQuoterDestChainConfigReturn(call(t.Context(), t, client, deployment.FeeQuoter20, ccip.FeeQuoterGetDestChainConfigCall(deployment.RemoteSelector), "latest"))
		requireNoError(t, err)
		return enabled
	case localsim.GateFeeQuoter16:
		enabled, err := ccip.DecodeFeeQuoterDestChainConfigReturn(call(t.Context(), t, client, deployment.FeeQuoter16, ccip.FeeQuoterGetDestChainConfigCall(deployment.RemoteSelector), "latest"))
		requireNoError(t, err)
		return enabled
	default:
		t.Fatalf("unknown gate %s", gate)
		return false
	}
}

func assertReorganizations(t *testing.T, client *localsim.Client, deployment localsim.Deployment) {
	t.Helper()
	disappears, err := client.Send20(t.Context(), deployment, localsim.SendOptions{Payload: []byte("disappears")})
	requireNoError(t, err)
	requireNoError(t, client.Reorganize(t.Context(), 1, nil))
	logs, err := client.Logs(t.Context(), disappears.BlockNumber, disappears.BlockNumber, []core.Address{deployment.OnRamp20})
	requireNoError(t, err)
	if len(logs) != 0 {
		t.Fatalf("removed send still has %d logs", len(logs))
	}
	exists, err := client.HasBlockHash(t.Context(), disappears.BlockHash)
	requireNoError(t, err)
	if exists {
		t.Fatal("removed block hash is still present")
	}

	reappears, err := client.Send20(t.Context(), deployment, localsim.SendOptions{Payload: []byte("reappears")})
	requireNoError(t, err)
	requireNoError(t, client.MineBlocks(t.Context(), 1))
	requireNoError(t, client.Reorganize(t.Context(), 2, []localsim.Replay{{TransactionHash: reappears.TransactionHash, BlockIndex: 1}}))
	logs, err = client.Logs(t.Context(), reappears.BlockNumber, reappears.BlockNumber+1, []core.Address{deployment.OnRamp20})
	requireNoError(t, err)
	if len(logs) != 1 {
		t.Fatalf("replayed send logs = %d", len(logs))
	}
	event, err := ccip.Decode(logs[0])
	requireNoError(t, err)
	send, ok := event.(ccip.Send)
	if !ok || send.MessageID != reappears.MessageID {
		t.Fatalf("replayed event = %#v", event)
	}
	if logs[0].BlockHash == reappears.BlockHash {
		t.Fatal("replayed send kept its old block hash")
	}

	head, err := client.Block(t.Context(), "latest")
	requireNoError(t, err)
	finalized, err := client.Block(t.Context(), "finalized")
	requireNoError(t, err)
	depth := head.Number - finalized.Number + 1
	if err := client.Reorganize(t.Context(), depth, nil); err == nil {
		t.Fatalf("reorganization below finalized block %d was accepted", finalized.Number)
	}
}
