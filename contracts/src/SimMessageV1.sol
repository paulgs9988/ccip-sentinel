// SPDX-License-Identifier: MIT
pragma solidity 0.8.24;

// Test stand-in codec for the packed 2.0 message used by local scenarios.
library SimMessageV1 {
  error InvalidMessage();
  error FieldTooLong();

  struct TokenTransfer {
    uint256 amount;
    bytes sourcePoolAddress;
    bytes sourceTokenAddress;
    bytes destTokenAddress;
    bytes tokenReceiver;
    bytes extraData;
  }

  struct Message {
    uint64 sourceChainSelector;
    uint64 destChainSelector;
    uint64 messageNumber;
    uint32 executionGasLimit;
    uint32 ccipReceiveGasLimit;
    bytes4 finality;
    bytes32 ccvAndExecutorHash;
    bytes onRampAddress;
    bytes offRampAddress;
    bytes sender;
    bytes receiver;
    bytes destBlob;
    bytes tokenTransfer;
    bytes data;
  }

  function encodeTokenTransfer(TokenTransfer memory transfer) internal pure returns (bytes memory) {
    return bytes.concat(
      bytes1(uint8(1)),
      bytes32(transfer.amount),
      _withU8Length(transfer.sourcePoolAddress),
      _withU8Length(transfer.sourceTokenAddress),
      _withU8Length(transfer.destTokenAddress),
      _withU8Length(transfer.tokenReceiver),
      _withU16Length(transfer.extraData)
    );
  }

  function encode(Message memory message) internal pure returns (bytes memory) {
    bytes memory fixedFields = bytes.concat(
      bytes1(uint8(1)),
      bytes8(message.sourceChainSelector),
      bytes8(message.destChainSelector),
      bytes8(message.messageNumber),
      bytes4(message.executionGasLimit),
      bytes4(message.ccipReceiveGasLimit),
      message.finality,
      message.ccvAndExecutorHash
    );
    bytes memory shortFields = bytes.concat(
      _withU8Length(message.onRampAddress),
      _withU8Length(message.offRampAddress),
      _withU8Length(message.sender),
      _withU8Length(message.receiver)
    );
    bytes memory longFields = bytes.concat(
      _withU16Length(message.destBlob), _withU16Length(message.tokenTransfer), _withU16Length(message.data)
    );
    return bytes.concat(fixedFields, shortFields, longFields);
  }

  function decode(bytes memory encoded) internal pure returns (Message memory message) {
    if (encoded.length < 79 || uint8(encoded[0]) != 1) revert InvalidMessage();
    uint256 cursor = 1;
    message.sourceChainSelector = uint64(_readUint(encoded, cursor, 8));
    cursor += 8;
    message.destChainSelector = uint64(_readUint(encoded, cursor, 8));
    cursor += 8;
    message.messageNumber = uint64(_readUint(encoded, cursor, 8));
    cursor += 8;
    message.executionGasLimit = uint32(_readUint(encoded, cursor, 4));
    cursor += 4;
    message.ccipReceiveGasLimit = uint32(_readUint(encoded, cursor, 4));
    cursor += 4;
    message.finality = bytes4(uint32(_readUint(encoded, cursor, 4)));
    cursor += 4;
    message.ccvAndExecutorHash = bytes32(_readUint(encoded, cursor, 32));
    cursor += 32;
    (message.onRampAddress, cursor) = _readU8Bytes(encoded, cursor);
    (message.offRampAddress, cursor) = _readU8Bytes(encoded, cursor);
    (message.sender, cursor) = _readU8Bytes(encoded, cursor);
    (message.receiver, cursor) = _readU8Bytes(encoded, cursor);
    (message.destBlob, cursor) = _readU16Bytes(encoded, cursor);
    (message.tokenTransfer, cursor) = _readU16Bytes(encoded, cursor);
    (message.data, cursor) = _readU16Bytes(encoded, cursor);
    if (cursor != encoded.length) revert InvalidMessage();
  }

  function _withU8Length(bytes memory value) private pure returns (bytes memory) {
    if (value.length > type(uint8).max) revert FieldTooLong();
    return bytes.concat(bytes1(uint8(value.length)), value);
  }

  function _withU16Length(bytes memory value) private pure returns (bytes memory) {
    if (value.length > type(uint16).max) revert FieldTooLong();
    return bytes.concat(bytes2(uint16(value.length)), value);
  }

  function _readU8Bytes(bytes memory encoded, uint256 cursor) private pure returns (bytes memory, uint256) {
    if (cursor >= encoded.length) revert InvalidMessage();
    uint256 length = uint8(encoded[cursor]);
    ++cursor;
    return (_slice(encoded, cursor, length), cursor + length);
  }

  function _readU16Bytes(bytes memory encoded, uint256 cursor) private pure returns (bytes memory, uint256) {
    uint256 length = _readUint(encoded, cursor, 2);
    cursor += 2;
    return (_slice(encoded, cursor, length), cursor + length);
  }

  function _readUint(bytes memory encoded, uint256 cursor, uint256 length) private pure returns (uint256 result) {
    if (cursor + length > encoded.length) revert InvalidMessage();
    for (uint256 i; i < length; ++i) {
      result = (result << 8) | uint8(encoded[cursor + i]);
    }
  }

  function _slice(bytes memory encoded, uint256 cursor, uint256 length) private pure returns (bytes memory result) {
    if (cursor + length > encoded.length) revert InvalidMessage();
    result = new bytes(length);
    for (uint256 i; i < length; ++i) {
      result[i] = encoded[cursor + i];
    }
  }
}
