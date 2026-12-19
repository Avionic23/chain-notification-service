package block_service

import (
	"context"
	"encoding/json"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/rabbitmq/amqp091-go"
	"math/big"
	"notification-service/evm-service/block-service/db"
	"notification-service/evm-service/decoder"
	"notification-service/internal/events"
	"sync"
	"time"
)

type Publisher interface {
	Publish(ctx context.Context, msg []byte) error
	Close() error
}

type Consumer interface {
	Consume(ctx context.Context) (<-chan amqp091.Delivery, <-chan *amqp091.Error, func(), error)
	Close() error
}

type Database interface {
	GetLatestUpdatedAddrs(updateAt uint64) ([]db.WalletAddress, error)
	Close() error
}

type BlockService struct {
	chainId         uint64
	url             string
	maxBlockTimeGap time.Time
	rpcClient       *ethclient.Client
	decoder         decoder.Decoder
	publisher       Publisher
	consumer        Consumer
	// internal memory related
	addrCache     map[string]struct{}
	mu            sync.RWMutex
	db            Database
	lastUpdatedAt uint64
	// graceful close related
	wg sync.WaitGroup
}

func NewBlockService(ctx context.Context,
	url string,
	maxBlockGapTime time.Time,
	publisher Publisher,
	consumer Consumer,
	db Database,
) (*BlockService, error) {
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
	walletAddrs, err := db.GetLatestUpdatedAddrs(0)
	if err != nil {
		return nil, err
	}
	addrCache := make(map[string]struct{})
	var lastUpdatedAt uint64
	for _, addr := range walletAddrs {
		if addr.IsDeleted {
			continue
		}
		addrCache[addr.Address] = struct{}{}
		if addr.UpdatedAt > lastUpdatedAt {
			lastUpdatedAt = addr.UpdatedAt
		}
	}
	return &BlockService{
		chainId:         chainId.Uint64(),
		url:             url,
		maxBlockTimeGap: maxBlockGapTime,
		rpcClient:       client,
		decoder:         decoder.NewDecoder(client, chainId.Uint64()),
		publisher:       publisher,
		consumer:        consumer,
		addrCache:       addrCache,
		mu:              sync.RWMutex{},
		db:              db,
		lastUpdatedAt:   lastUpdatedAt,
	}, nil
}

func (bs *BlockService) updateWalletAddresses(ctx context.Context) error {
	defer bs.wg.Done()
	ticker := time.Tick(5 * time.Second)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker:
			updatedWalletAddrs, err := bs.db.GetLatestUpdatedAddrs(bs.lastUpdatedAt)
			if err != nil {
				// retry/backoff
			}
			lastUpdatedAt := bs.lastUpdatedAt
			for _, addr := range updatedWalletAddrs {
				bs.mu.Lock()
				if addr.IsDeleted {
					delete(bs.addrCache, addr.Address)
				} else {
					bs.addrCache[addr.Address] = struct{}{}
				}
				bs.mu.Unlock()
				if addr.UpdatedAt > lastUpdatedAt {
					lastUpdatedAt = addr.UpdatedAt
				}
			}
			bs.lastUpdatedAt = lastUpdatedAt
		}
	}
}

func (bs *BlockService) Close() {
	bs.wg.Wait()
	bs.publisher.Close()
	bs.consumer.Close()
	bs.db.Close()
	bs.rpcClient.Close()
}

func (bs *BlockService) ProcessBlock(ctx context.Context) error {
	bs.wg.Add(1)
	defer bs.wg.Done()
	bs.wg.Add(1)
	go bs.updateWalletAddresses(ctx)
outerLoop:
	for {
		deliveries, closed, unsubscribe, err := bs.consumer.Consume(ctx)
		if err != nil {
			// retry/backoff
			return err
		}
		for {
			select {
			case <-ctx.Done():
				unsubscribe()
				return ctx.Err()
			case <-closed:
				continue outerLoop
			case d, ok := <-deliveries:
				if !ok {
					unsubscribe()
					continue outerLoop
				}
				// 1. decode msg into struct and check chainId before processing
				blkEvent := events.BlockEvent{}
				switch d.ContentType {
				default:
					if err = json.Unmarshal(d.Body, &blkEvent); err != nil {
						d.Nack(false, false)
						// log Ack/Nack failure and add count to metrics
						continue
					}
				}
				if blkEvent.ChainID != bs.chainId {
					d.Nack(false, true)
					continue
				}
				// 2. check whether block is old by timestamp by comparing with maximum timespan, ack if exceeded
				parentCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				blockHeader, err := bs.rpcClient.HeaderByNumber(parentCtx, big.NewInt(int64(blkEvent.Number)))
				cancel()
				if err != nil {
					// retry/backoff
					d.Nack(false, true)
					continue
				}
				if blockHeader.Time < uint64(time.Now().Sub(bs.maxBlockTimeGap)) {
					d.Ack(false)
					continue
				}
				// 3. try to fetch the block info, retry if fails, put to dead-letter queue after fixed amount of retries
				parentCtx, cancel = context.WithTimeout(ctx, 5*time.Second)
				targetBlock, err := bs.rpcClient.BlockByNumber(parentCtx, big.NewInt(int64(blkEvent.Number)))
				cancel()
				if err != nil {
					// retry/backoff
					d.Nack(false, true)
					continue
				}
				blockHash, blockNumber := targetBlock.Hash(), rpc.BlockNumber(blkEvent.Number)
				parentCtx, cancel = context.WithTimeout(ctx, 5*time.Second)
				blkReceipts, err := bs.rpcClient.BlockReceipts(parentCtx, rpc.BlockNumberOrHash{
					BlockNumber: &blockNumber,
					BlockHash:   &blockHash,
				})
				cancel()
				if err != nil {
					// retry/backoff
					d.Nack(false, true)
					continue
				}
				// 4. fetch every transaction type and publish it to the next queue, ack after all successfully sent
				txEvents := bs.decoder.Decode(blkReceipts, targetBlock)
				validTxEvents := make([]events.TxEvent, 0)
				for _, txEvent := range txEvents {
					_, ok1 := bs.addrCache[txEvent.From]
					_, ok2 := bs.addrCache[txEvent.To]
					if ok1 || ok2 {
						validTxEvents = append(validTxEvents, txEvent)
					}
				}
				b, _ := json.Marshal(validTxEvents)
				parentCtx, cancel = context.WithTimeout(ctx, 5*time.Second)
				err = bs.publisher.Publish(parentCtx, b)
				cancel()
				if err != nil {
					// retry/backoff
					d.Nack(false, true)
					continue
				}
				d.Ack(false)
			}
		}
	}
}
