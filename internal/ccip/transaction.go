package ccip

import (
	"encoding/binary"
	"fmt"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

const (
	SelectorExecute16DON    uint32 = 0xf58e03fc
	SelectorManualExecute16 uint32 = 0x5e7bb008
	SelectorExecute20       uint32 = 0x3b81ab9b
)

const (
	SignatureExecute16DON    = "execute(bytes32[2],bytes)"
	SignatureManualExecute16 = "manuallyExecute((uint64,((bytes32,uint64,uint64,uint64,uint64),bytes,bytes,address,uint256,(bytes,address,uint32,bytes,uint256)[])[],bytes[][],bytes32[],uint256)[],(uint256,uint32[])[][])"
	SignatureExecute20       = "execute(bytes,address[],bytes[],uint32)"
)

// ExecutionCallKind identifies a transaction entry point relevant to an
// execution event.
type ExecutionCallKind uint8

const (
	ExecutionCallUnknown ExecutionCallKind = iota
	ExecutionCallDON16
	ExecutionCallManual16
	ExecutionCallDirect20
)

// ClassifyExecutionCall classifies the first four calldata bytes.
func ClassifyExecutionCall(input []byte) ExecutionCallKind {
	if len(input) < 4 {
		return ExecutionCallUnknown
	}
	switch binary.BigEndian.Uint32(input[:4]) {
	case SelectorExecute16DON:
		return ExecutionCallDON16
	case SelectorManualExecute16:
		return ExecutionCallManual16
	case SelectorExecute20:
		return ExecutionCallDirect20
	default:
		return ExecutionCallUnknown
	}
}

// Execute20Details is the public verifier information carried by a direct
// OffRamp 2.0 execute call.
type Execute20Details struct {
	Verifiers        []core.Address
	GasLimitOverride bool
}

// DecodeExecute20Call decodes the calldata of a direct OffRamp 2.0 call
// execute(bytes,address[],bytes[],uint32). Malformed calldata gives a
// *DecodeError with reason layout.
func DecodeExecute20Call(input []byte) (Execute20Details, error) {
	v, err := decodeExecute20Call(input)
	return v, viewError("execute call", err)
}

func decodeExecute20Call(input []byte) (Execute20Details, error) {
	if len(input) < 4 || binary.BigEndian.Uint32(input[:4]) != SelectorExecute20 {
		return Execute20Details{}, fmt.Errorf("not a direct 2.0 execute call")
	}
	d := abiDecoder{data: input[4:]}
	if len(d.data) < 4*abiWord {
		return Execute20Details{}, fmt.Errorf("%w: execute head outside input", errABI)
	}
	if _, err := d.dynamicBytes(0, 0); err != nil {
		return Execute20Details{}, fmt.Errorf("encoded message: %w", err)
	}
	start, count, err := d.staticArray(abiWord, 0, 1)
	if err != nil {
		return Execute20Details{}, fmt.Errorf("verifiers: %w", err)
	}
	verifiers := make([]core.Address, count)
	for i := range count {
		verifiers[i], err = d.address(start + i*abiWord)
		if err != nil {
			return Execute20Details{}, fmt.Errorf("verifier %d: %w", i, err)
		}
	}
	if err := validateBytesArray(d, 2*abiWord, 0); err != nil {
		return Execute20Details{}, fmt.Errorf("verifier results: %w", err)
	}
	gas, err := d.uint32(3 * abiWord)
	if err != nil {
		return Execute20Details{}, fmt.Errorf("gas limit override: %w", err)
	}
	return Execute20Details{Verifiers: verifiers, GasLimitOverride: gas != 0}, nil
}
