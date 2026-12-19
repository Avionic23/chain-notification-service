package decoder

import (
	"errors"
	"fmt"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
	"math/big"
	"notification-service/internal/events"
	"strings"
	"time"
)

var (
	ERC20TransferEvent         = common.HexToHash("0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef")
	ERC1155SingleTransferEvent = common.HexToHash("0xc3d58168c5ae7397731d063d5bbf3d657854427343f4c083240f7aacaa2d0f62")
	ERC1155BatchTransferEvent  = common.HexToHash("0x4a39dc06d4c0dbc64b70af90fd698a233a518aa5d07e595d983b8c0526c8f7fb")
)

type Decoder struct {
	client  *ethclient.Client
	chainId uint64
}

func NewDecoder(client *ethclient.Client, chainId uint64) Decoder {
	return Decoder{
		client:  client,
		chainId: chainId,
	}
}

func logEventID(chainID uint64, hash common.Hash, index int) string {
	return fmt.Sprintf("%d:%s:log:%d", chainID, hash.Hex(), index)
}

func nativeEventID(chainID uint64, hash common.Hash) string {
	return fmt.Sprintf("%d:%s:native", chainID, hash.Hex())
}

func (d *Decoder) Decode(blkReceipts []*types.Receipt, targetBlock *types.Block) []events.TxEvent {
	txEvents := make([]events.TxEvent, 0)
	blkReceiptStatusMap := make(map[common.Hash]bool)
	for _, r := range blkReceipts {
		if r.Status != types.ReceiptStatusSuccessful {
			continue
		}
		blkReceiptStatusMap[r.TxHash] = true
		for i, xlog := range r.Logs {
			switch len(xlog.Topics) {
			case 3:
				event, err := d.processERC20Log(xlog, i)
				if err != nil {
					// log error
				}
				txEvents = append(txEvents, event)
			case 4:
				switch xlog.Topics[0].String() {
				case ERC20TransferEvent.String():
					event, err := d.processERC721Log(xlog, i)
					if err != nil {
						// log error
					}
					txEvents = append(txEvents, event)
				case ERC1155SingleTransferEvent.String():
					event, err := d.processErc1155SingleTransLog(xlog, i)
					if err != nil {
						// log error
					}
					txEvents = append(txEvents, event)
				case ERC1155BatchTransferEvent.String():
					event, err := d.processErc1155BatchTransLog(xlog, i)
					if err != nil {
						// log error
					}
					txEvents = append(txEvents, event)
				}
			}
		}
	}
	for _, tx := range targetBlock.Transactions() {
		if blkReceiptStatusMap[tx.Hash()] {
			event, err := d.processNativeTransfers(tx, targetBlock)
			if err != nil {
				// log error
			}
			txEvents = append(txEvents, event)
		}
	}
	return txEvents
}

func (d *Decoder) processNativeTransfers(transaction *types.Transaction, block *types.Block) (events.TxEvent, error) {
	if transaction.Value() == nil || len(transaction.Value().Bits()) == 0 {
		return events.TxEvent{}, errors.New("non-existent value")
	}
	signer := types.LatestSignerForChainID(big.NewInt(int64(d.chainId)))
	fromAddr, err := types.Sender(signer, transaction)
	if err != nil {
		return events.TxEvent{}, err
	}

	var (
		blockNumber uint64
		toAddr      string
		value       string
	)
	if block.Header() != nil && block.Header().Number != nil {
		blockNumber = block.Header().Number.Uint64()
	}
	if transaction.To() != nil {
		toAddr = transaction.To().String()
	}
	if transaction.Value() != nil {
		value = transaction.Value().String()
	}

	event := events.TxEvent{
		ChainId:     d.chainId,
		EventID:     nativeEventID(d.chainId, transaction.Hash()),
		Type:        "native",
		Hash:        transaction.Hash().String(),
		From:        strings.ToLower(fromAddr.String()),
		To:          strings.ToLower(toAddr),
		Value:       value,
		BlockNumber: blockNumber,
		Time:        transaction.Time(),
		CreateTime:  time.Now(),
	}
	return event, nil
}

func (d *Decoder) processERC20Log(xlog *types.Log, index int) (events.TxEvent, error) {
	value := new(big.Int)
	value.SetBytes(xlog.Data)

	event := events.TxEvent{
		ChainId:     d.chainId,
		EventID:     logEventID(d.chainId, xlog.TxHash, index),
		Type:        "erc20",
		Hash:        xlog.TxHash.String(),
		From:        strings.ToLower(common.BytesToAddress(xlog.Topics[1].Bytes()).String()),
		To:          strings.ToLower(common.BytesToAddress(xlog.Topics[2].Bytes()).String()),
		Value:       value.String(),
		BlockNumber: xlog.BlockNumber,
		Time:        time.Unix(int64(xlog.BlockTimestamp), 0),
		CreateTime:  time.Now(),
	}
	return event, nil
}

func (d *Decoder) processERC721Log(xlog *types.Log, index int) (events.TxEvent, error) {
	event := events.TxEvent{
		ChainId:     d.chainId,
		EventID:     logEventID(d.chainId, xlog.TxHash, index),
		Type:        "erc721",
		Hash:        xlog.TxHash.String(),
		From:        strings.ToLower(common.BytesToAddress(xlog.Topics[1].Bytes()).String()),
		To:          strings.ToLower(common.BytesToAddress(xlog.Topics[2].Bytes()).String()),
		BlockNumber: xlog.BlockNumber,
		Time:        time.Unix(int64(xlog.BlockTimestamp), 0),
		CreateTime:  time.Now(),
	}
	return event, nil
}

func (d *Decoder) processErc1155SingleTransLog(xlog *types.Log, index int) (events.TxEvent, error) {
	event := events.TxEvent{
		ChainId:     d.chainId,
		EventID:     logEventID(d.chainId, xlog.TxHash, index),
		Type:        "erc1155",
		Hash:        xlog.TxHash.String(),
		From:        strings.ToLower(common.BytesToAddress(xlog.Topics[1].Bytes()).String()),
		To:          strings.ToLower(common.BytesToAddress(xlog.Topics[2].Bytes()).String()),
		BlockNumber: xlog.BlockNumber,
		Time:        time.Unix(int64(xlog.BlockTimestamp), 0),
		CreateTime:  time.Now(),
	}
	return event, nil
}

func (d *Decoder) processErc1155BatchTransLog(xlog *types.Log, index int) (events.TxEvent, error) {
	event := events.TxEvent{
		ChainId:     d.chainId,
		EventID:     logEventID(d.chainId, xlog.TxHash, index),
		Type:        "erc1155",
		Hash:        xlog.TxHash.String(),
		From:        strings.ToLower(common.BytesToAddress(xlog.Topics[1].Bytes()).String()),
		To:          strings.ToLower(common.BytesToAddress(xlog.Topics[2].Bytes()).String()),
		BlockNumber: xlog.BlockNumber,
		Time:        time.Unix(int64(xlog.BlockTimestamp), 0),
		CreateTime:  time.Now(),
	}
	return event, nil
}
