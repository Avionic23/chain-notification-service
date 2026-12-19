package chain_service

import (
	"context"
	"encoding/json"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
	"notification-service/internal/events"
	"time"
)

//type TransactionType int
//
//const (
//	NATIVE TransactionType = iota
//	ERC
//)
//
//type Transaction struct {
//	Type string `json:"type"`
//	Data []byte `json:"data"`
//}
//
//func (t TransactionType) String() string {
//	switch t {
//	case NATIVE:
//		return "native"
//	case ERC:
//		return "erc"
//	}
//	return "unknown"
//}

type Database interface {
	GetLastBlock(chainId uint64) (uint64, error)
	SaveLastBlock(chainId, blockNumber uint64) error
}

type Publisher interface {
	Publish(ctx context.Context, msg []byte) error
	Close() error
}

type ChainService struct {
	chainId   uint64
	url       string
	client    *ethclient.Client
	db        Database
	publisher Publisher
}

func NewChainService(ctx context.Context, publisher Publisher, db Database, url string) (*ChainService, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, err := rpc.DialContext(ctx, url)
	if err != nil {
		return nil, err
	}
	clientCtx, clientCancel := context.WithTimeout(ctx, 5*time.Second)
	defer clientCancel()
	client := ethclient.NewClient(conn)
	chainId, err := client.ChainID(clientCtx)
	if err != nil {
		return nil, err
	}
	return &ChainService{
		chainId:   chainId.Uint64(),
		url:       url,
		client:    client,
		db:        db,
		publisher: publisher,
	}, nil
}

func (cs *ChainService) ProcessChain(ctx context.Context) error {
	defer cs.publisher.Close()
	defer cs.client.Close()
	lastBlock, err := cs.db.GetLastBlock(cs.chainId)
	if err != nil {
		return err
	}
	startBlock := lastBlock + 1
	for {
		select {
		case <-ctx.Done():
			return nil
		default:
			ctxChild, cancel := context.WithTimeout(ctx, 10*time.Second)
			endBlock, err := cs.client.BlockNumber(ctxChild)
			cancel()
			if err != nil {
				// 1. retry/backoff mechanism in case of rate limit/short-lived errors // 2. possible circuit breaker in case of context/long-lived errors
				time.Sleep(5 * time.Second)
				continue
			}
			for ; startBlock <= endBlock; startBlock++ {
				event := events.BlockEvent{
					ChainID:    cs.chainId,
					Number:     startBlock,
					ProducedAt: time.Now(),
				}
				b, _ := json.Marshal(event)
				childCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				err = cs.publisher.Publish(childCtx, b)
				cancel()
				if err != nil {
					// retry/backoff
				}
			}
			err = cs.db.SaveLastBlock(cs.chainId, startBlock-1)
			if err != nil {
				// retry/backoff
			}
		}
	}
}

//func (cs *ChainService) ProcessBlockWorker(ctx context.Context) {
//	defer func() {
//		err := recover()
//		if err != nil {
//			fmt.Printf("process block panic: %v", err)
//		}
//	}()
//	defer cs.wg.Done()
//	for {
//		select {
//		case block := <-cs.blockQueue:
//			err := cs.processBlock(ctx, block)
//			if err != nil {
//				// retry backoff mechanism
//			}
//		case <-ctx.Done():
//			return
//		}
//	}
//}
//
//func (cs *ChainService) processBlock(ctx context.Context, blockHeight uint64) error {
//	blkTimeout, blkCancel := context.WithTimeout(ctx, 10*time.Second)
//	defer blkCancel()
//	targetBlock, err := cs.client.BlockByNumber(blkTimeout, big.NewInt(int64(blockHeight)))
//	if err != nil {
//		return err
//	}
//	receiptTimeout, receiptCancel := context.WithTimeout(ctx, 10*time.Second)
//	defer receiptCancel()
//	blockHash, blockNumber := targetBlock.Hash(), rpc.BlockNumber(blockHeight)
//	blkReceipts, err := cs.client.BlockReceipts(receiptTimeout, rpc.BlockNumberOrHash{
//		BlockNumber: &blockNumber,
//		BlockHash:   &blockHash,
//	})
//	if err != nil {
//		return err
//	}
//	blkReceiptStatusMap := make(map[common.Hash]struct{})
//	for _, r := range blkReceipts {
//		if r.Status != types.ReceiptStatusSuccessful {
//			continue
//		}
//		blkReceiptStatusMap[r.TxHash] = struct{}{}
//		for _, xlog := range r.Logs {
//			b, err := json.Marshal(xlog)
//			if err != nil {
//				continue
//			}
//			tx := Transaction{
//				Type: ERC.String(),
//				data: b,
//			}
//			b, err = json.Marshal(tx)
//			if err != nil {
//				continue
//			}
//			err = cs.txQueue.Publish(ctx, b)
//			if err != nil {
//				// retry/backoff mechanism
//			}
//		}
//	}
//	for _, tx := range targetBlock.Transactions() {
//		if _, ok := blkReceiptStatusMap[tx.Hash()]; !ok {
//			continue
//		}
//		b, err := json.Marshal(tx)
//		if err != nil {
//			continue
//		}
//		tx := Transaction{
//			Type: NATIVE.String(),
//			data: b,
//		}
//		b, err = json.Marshal(tx)
//		if err != nil {
//			continue
//		}
//		err = cs.txQueue.Publish(ctx, b)
//		if err != nil {
//			// retry/backoff mechanism
//		}
//	}
//	return nil
//}
//
//func (cs *ChainService) GracefulShutdown() {
//	cs.wg.Wait()
//	queueIndex := 0
//	for {
//		select {
//		case blockNumber, ok := <-cs.blockQueue:
//			if !ok {
//				return
//			}
//			if queueIndex == 0 {
//				err := cs.db.SaveLastBlock(cs.uniqueId, blockNumber-1)
//				if err != nil {
//					fmt.Println(err)
//					// retry/backoff mechanism
//				}
//			}
//			queueIndex++
//		}
//	}
//}
