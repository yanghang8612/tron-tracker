package tron

import (
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"time"

	"tron-tracker/common"
	"tron-tracker/config"
	"tron-tracker/database"
	"tron-tracker/database/models"
	modeltypes "tron-tracker/database/models/types"
	"tron-tracker/net"
	"tron-tracker/tron/types"

	"go.uber.org/zap"
)

const TransferTopic = "ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"

type Tracker struct {
	db *database.RawDB

	isCatching bool
	reporter   *common.Reporter
	loopWG     sync.WaitGroup
	quitCh     chan struct{}

	filters map[string]chan<- types.Log

	activityMonitor *ActivityMonitor

	blockNumAtLastCheck uint
	fetchRetry          blockFetchRetry

	logger *zap.SugaredLogger
}

type transferData struct {
	From   string
	To     string
	Amount modeltypes.BigInt
}

func NewTracker(
	db *database.RawDB,
	monitorCfg *config.OnChainMonitorConfig,
	defiCfg *config.DeFiConfig,
	validTokens [][]string,
) *Tracker {
	var exchangeLookup ExchangeLookup
	if db != nil {
		exchangeLookup = func(addr string) (string, bool) {
			ex := db.GetExchange(addr)
			if ex == nil {
				return "", false
			}
			if ex.OriginName != "" && !strings.EqualFold(ex.OriginName, ex.Name) {
				return fmt.Sprintf("Exchange: %s (%s)", ex.Name, ex.OriginName), true
			}
			return "Exchange: " + ex.Name, true
		}
	}

	return &Tracker{
		db: db,

		isCatching: true,
		reporter: common.NewReporter(1000, 60*time.Second, 0, func(rs common.ReporterState) string {
			return fmt.Sprintf("Tracked [%d] blocks in [%.2fs], speed [%.2fblocks/sec]", rs.CountInc, rs.ElapsedTime, float64(rs.CountInc)/rs.ElapsedTime)
		}),
		quitCh: make(chan struct{}),

		filters: make(map[string]chan<- types.Log),

		activityMonitor: NewActivityMonitorWithDeps(monitorCfg, ActivityMonitorDeps{
			DeFi:           defiCfg,
			ValidTokens:    validTokens,
			ExchangeLookup: exchangeLookup,
		}),

		blockNumAtLastCheck: db.GetLastTrackedBlockNum(),

		logger: zap.S().Named("[tracker]"),
	}
}

func (t *Tracker) Start() {
	t.db.Start()

	t.loopWG.Add(1)
	go t.loop()

	t.logger.Info("Tracker started")
}

func (t *Tracker) Stop() {
	close(t.quitCh)
	t.loopWG.Wait()
	t.activityMonitor.Close()
}

func (t *Tracker) IsTracking() bool {
	defer func() {
		t.blockNumAtLastCheck = t.db.GetLastTrackedBlockNum()
	}()
	return t.blockNumAtLastCheck != t.db.GetLastTrackedBlockNum()
}

func (t *Tracker) Report() {
	if !t.isCatching {
		t.logger.Infof("Status report, latest tracked block [%d](%s)",
			t.db.GetLastTrackedBlockNum(),
			time.Unix(t.db.GetLastTrackedBlockTime(), 0).Format("2006-01-02 15:04:05"))
	}
}

func (t *Tracker) AddFilter(address, topic string, logCh chan<- types.Log) {
	address = strings.ToLower(address)
	if strings.HasPrefix(address, "0x") {
		address = address[2:]
	}

	topic = strings.ToLower(topic)
	if strings.HasPrefix(topic, "0x") {
		topic = topic[2:]
	}

	t.filters[address+topic] = logCh
}

func (t *Tracker) loop() {
	for {
		select {
		case <-t.quitCh:
			t.logger.Info("Tracker quit, start closing rawdb")
			t.db.Close()
			t.logger.Info("Tracker quit, rawdb closed")
			t.loopWG.Done()
			return
		default:
			t.doTrackBlock()
		}
	}
}

func (t *Tracker) doTrackBlock() {
	height := t.db.GetLastTrackedBlockNum() + 1
	block, err := net.GetBlockByHeight(height)
	if err != nil {
		t.fetchRetry.failure(t.logger, time.Now(), height, "get block: "+err.Error())
		time.Sleep(time.Second)
		return
	}
	block.BlockHeader.RawData.Timestamp /= 1000

	if block.BlockHeader.RawData.Number == 0 {
		time.Sleep(1 * time.Second)
		return
	}

	if time.Now().Unix()-block.BlockHeader.RawData.Timestamp < 10 {
		// Catch up with the latest block
		if t.isCatching {
			t.isCatching = false
			t.logger.Infof("Catching up with the latest block [%d]", block.BlockHeader.RawData.Number)
		}
	} else if shouldReport, reportContent := t.reporter.Add(1); shouldReport {
		nowBlock, _ := net.GetNowBlock()
		nowBlockNumber := nowBlock.BlockHeader.RawData.Number
		trackedBlockNumber := block.BlockHeader.RawData.Number
		t.logger.Infof("%s, tracking progress [%d] => [%d], left blocks [%d]", reportContent, trackedBlockNumber, nowBlockNumber, nowBlockNumber-trackedBlockNumber)
	}

	txInfoList, err := net.GetTransactionInfoList(t.db.GetLastTrackedBlockNum() + 1)
	// This happens when fetching the block from FullNode succeeds,
	// but fetching the info of the transactions in the block fails.
	if err != nil {
		t.fetchRetry.failure(t.logger, time.Now(), height, "get transaction info: "+err.Error())
		time.Sleep(time.Second)
		return
	}

	// FullNode/TronGrid can transiently return fewer entries than the block's
	// transactions (tx-info indexer lag, an out-of-sync replica behind the LB,
	// a reorg between the two calls). Bail and let loop() refetch both sides
	// consistently rather than indexing into the shorter txInfoList.
	if len(txInfoList) != len(block.Transactions) {
		t.fetchRetry.failure(t.logger, time.Now(), height,
			fmt.Sprintf("transaction info count=%d, block transaction count=%d", len(txInfoList), len(block.Transactions)))
		time.Sleep(1 * time.Second)
		return
	}
	t.fetchRetry.recovered(t.logger, time.Now(), height)

	transactions := make([]*models.Transaction, 0)
	t.db.SetLastTrackedBlock(block)
	for idx, tx := range block.Transactions {
		var txToDB = &models.Transaction{
			Index:     uint16(idx),
			OwnerAddr: common.EncodeToBase58(tx.RawData.Contract[0].Parameter.Value["owner_address"].(string)),
			Height:    block.BlockHeader.RawData.Number,
			Type:      types.ConvertType(tx.RawData.Contract[0].Type),
			Fee:       txInfoList[idx].Fee,
		}

		if len(tx.RawData.Data) > 0 {
			txToDB.WithMemo = true
		}

		txToDB.NetUsage = txInfoList[idx].Receipt.NetUsage
		txToDB.NetFee = txInfoList[idx].Receipt.NetFee
		txToDB.Result = types.ConvertResult(txInfoList[idx].Receipt.Result)
		txToDB.SigCount = uint8(len(tx.Signature))
		if txToDB.Type == 1 {
			txToDB.Name = "TRX"
			txToDB.FromAddr = txToDB.OwnerAddr
			txToDB.ToAddr = common.EncodeToBase58(tx.RawData.Contract[0].Parameter.Value["to_address"].(string))

			amount := int64(tx.RawData.Contract[0].Parameter.Value["amount"].(float64))
			txToDB.SetAmount(amount)
			// The TRX charger should charge more than 1 TRX on a successful tx.
			if shouldSaveTRXCharger(txInfoList[idx].Result, txToDB.Result, amount) {
				t.db.SaveCharger(txToDB.FromAddr, txToDB.ToAddr, txToDB.Name)
			}
		} else if txToDB.Type == 2 {
			name, _ := hex.DecodeString(tx.RawData.Contract[0].Parameter.Value["asset_name"].(string))
			txToDB.Name = string(name)
			txToDB.FromAddr = txToDB.OwnerAddr
			txToDB.ToAddr = common.EncodeToBase58(tx.RawData.Contract[0].Parameter.Value["to_address"].(string))
			txToDB.SetAmount(int64(tx.RawData.Contract[0].Parameter.Value["amount"].(float64)))
		} else if txToDB.Type == 11 {
			txToDB.SetAmount(int64(tx.RawData.Contract[0].Parameter.Value["frozen_balance"].(float64)))
		} else if txToDB.Type == 12 {
			txToDB.SetAmount(txInfoList[idx].UnfreezeAmount)
		} else if txToDB.Type == 13 {
			txToDB.SetAmount(txInfoList[idx].WithdrawAmount)
		} else if txToDB.Type == 30 || txToDB.Type == 31 {
			txToDB.Name = common.EncodeToBase58(txInfoList[idx].ContractAddress)
			if value, ok := tx.RawData.Contract[0].Parameter.Value["data"]; ok && txToDB.Type == 31 {
				data := value.(string)
				if len(data) >= 8 {
					txToDB.Method = data[:8]
				}

				if td, isTransfer := convertTransferData(txToDB.OwnerAddr, data); isTransfer {
					txToDB.FromAddr = td.From
					txToDB.ToAddr = td.To
					txToDB.Amount = td.Amount
				}
			}
			txToDB.EnergyTotal = txInfoList[idx].Receipt.EnergyUsageTotal
			txToDB.EnergyFee = txInfoList[idx].Receipt.EnergyFee
			txToDB.EnergyUsage = txInfoList[idx].Receipt.EnergyUsage
			txToDB.EnergyOriginUsage = txInfoList[idx].Receipt.OriginEnergyUsage
		} else if txToDB.Type == 54 {
			txToDB.SetAmount(int64(tx.RawData.Contract[0].Parameter.Value["frozen_balance"].(float64)))
		} else if txToDB.Type == 55 {
			txToDB.SetAmount(int64(tx.RawData.Contract[0].Parameter.Value["unfreeze_balance"].(float64)))
		} else if txToDB.Type == 56 {
			txToDB.SetAmount(txInfoList[idx].WithdrawExpireAmount)
		} else if txToDB.Type == 57 {
			txToDB.ToAddr = common.EncodeToBase58(tx.RawData.Contract[0].Parameter.Value["receiver_address"].(string))
			txToDB.SetAmount(int64(tx.RawData.Contract[0].Parameter.Value["balance"].(float64)))
		} else if txToDB.Type == 58 {
			txToDB.ToAddr = common.EncodeToBase58(tx.RawData.Contract[0].Parameter.Value["receiver_address"].(string))
			txToDB.SetAmount(int64(tx.RawData.Contract[0].Parameter.Value["balance"].(float64)))
		} else if txToDB.Type == 59 {
			amount := int64(0)
			for _, entry := range txInfoList[idx].CancelUnfreezeV2Amount {
				amount += entry.Value
			}
			txToDB.SetAmount(amount)
		}

		// If the resource is ENERGY, add 100 to the type
		if resource, ok := tx.RawData.Contract[0].Parameter.Value["resource"]; ok && resource.(string) == "ENERGY" {
			txToDB.Type += 100
		}

		transactions = append(transactions, txToDB)

		if !t.isCatching {
			calledContract := calledContractAddress(tx, txToDB.Name)
			t.activityMonitor.ReportExecutionTimeout(txInfoList[idx], block.BlockHeader.RawData.Number, uint16(idx))
			t.activityMonitor.ReportProposalCreate(tx, block.BlockHeader.RawData.Number, uint16(idx), txInfoList[idx].ID)
			t.activityMonitor.ReportCreateSmartContractHashFields(
				tx,
				block.BlockHeader.RawData.Number,
				uint16(idx),
				txInfoList[idx].ID,
			)
			t.activityMonitor.ReportPermissionUpdate(
				tx,
				txInfoList[idx],
				block.BlockHeader.RawData.Number,
				uint16(idx),
			)
			t.activityMonitor.ReportProxyUpgrades(
				tx,
				txInfoList[idx],
				block.BlockHeader.RawData.Number,
				uint16(idx),
			)
			t.activityMonitor.ReportDeFiFlashloanV1Swap(
				tx,
				txInfoList[idx],
				block.BlockHeader.RawData.Number,
				uint16(idx),
				calledContract,
			)
			t.activityMonitor.ReportIfLarge(txToDB, txInfoList[idx].ID)
			t.activityMonitor.ReportSuicideWithStake2(
				txInfoList[idx].InternalTxs,
				block.BlockHeader.RawData.Number,
				uint16(idx),
				txInfoList[idx].ID,
				calledContract,
			)
		}

		txSucceeded := txInfoList[idx].Result != "FAILED" && txToDB.Result == 1
		for _, log := range txInfoList[idx].Logs {
			if txSucceeded {
				if fromAddr, toAddr, tokenAddr, ok := parseTRC20ChargerTransfer(log); ok {
					t.db.SaveCharger(fromAddr, toAddr, tokenAddr)
				}
			}

			if len(log.Topics) > 0 {
				if logCh, ok := t.filters[log.Address+log.Topics[0]]; ok {
					log.ID = txInfoList[idx].ID
					logCh <- log
				}
			}
		}

		for _, internalTx := range txInfoList[idx].InternalTxs {
			if !internalTx.Rejected && internalTx.Note == "63616c6c" &&
				common.EncodeToBase58(internalTx.To) == database.USDT {
				if td, isTransfer := convertTransferData(common.EncodeToBase58(internalTx.From), internalTx.Data); isTransfer {
					var transferTxToDB = &models.Transaction{
						Height: block.BlockHeader.RawData.Number,
						Index:  uint16(idx),
						Type:   models.TransferType,
						Result: 1,
						Name:   database.USDT,
					}

					transferTxToDB.FromAddr = td.From
					transferTxToDB.ToAddr = td.To
					transferTxToDB.Amount = td.Amount

					var percent = float64(internalTx.EnergyUsed) / float64(txToDB.EnergyTotal)
					transferTxToDB.Fee = int64(float64(txToDB.Fee) * percent)
					transferTxToDB.EnergyTotal = internalTx.EnergyUsed
					transferTxToDB.EnergyUsage = int64(float64(txToDB.EnergyUsage) * percent)
					transferTxToDB.EnergyOriginUsage = int64(float64(txToDB.EnergyOriginUsage) * percent)

					transactions = append(transactions, transferTxToDB)
					if !t.isCatching {
						t.activityMonitor.ReportIfLarge(transferTxToDB, txInfoList[idx].ID)
					}
				}
			}
		}
	}
	// Persist this block before advancing — never skip a block, or restart-resume
	// (MAX(height)) would leave a permanent hole. Retry indefinitely on failure,
	// but bail out on shutdown so Stop() can't hang; the abandoned block is simply
	// re-tracked from MAX(height) on the next start.
	for {
		if err := t.db.SaveTransactions(transactions); err == nil {
			break
		}
		t.logger.Errorf("save block [%d] transactions failed, retrying: %v",
			block.BlockHeader.RawData.Number, err)
		select {
		case <-t.quitCh:
			return
		case <-time.After(1 * time.Second):
		}
	}
}

func shouldSaveTRXCharger(txResult string, receiptResult uint8, amount int64) bool {
	return txResult != "FAILED" && receiptResult == 1 && amount > 1_000_000
}

func decodeTopicAddress(topicHex string) (string, bool) {
	if len(topicHex) != 64 {
		return "", false
	}
	raw, err := hex.DecodeString(topicHex)
	if err != nil || len(raw) != 32 {
		return "", false
	}
	for _, b := range raw[:12] {
		if b != 0 {
			return "", false
		}
	}
	return common.EncodeToBase58(topicHex[24:]), true
}

func decodeContractAddress(addrHex string) (string, bool) {
	if len(addrHex) != 40 && len(addrHex) != 42 {
		return "", false
	}
	raw, err := hex.DecodeString(addrHex)
	if err != nil {
		return "", false
	}
	if len(raw) == 21 && raw[0] != 0x41 {
		return "", false
	}
	if len(raw) != 20 && len(raw) != 21 {
		return "", false
	}
	return common.EncodeToBase58(addrHex), true
}

// parseTRC20ChargerTransfer extracts (from, to, token) from a TRC20 Transfer
// log when the transferred amount is strictly positive. Zero-value transfers
// (including direct transferFrom poisoning calls) and malformed logs are
// ignored; strict hex decoding + big.Int.SetBytes avoids int64 overflow on
// 18-decimal token amounts and rejects non-hex or multi-word payloads.
func parseTRC20ChargerTransfer(log types.Log) (fromAddr, toAddr, tokenAddr string, ok bool) {
	if len(log.Topics) != 3 || log.Topics[0] != TransferTopic {
		return "", "", "", false
	}
	if len(log.Data) == 0 || len(log.Data) > 64 {
		return "", "", "", false
	}
	dataBytes, err := hex.DecodeString(log.Data)
	if err != nil || len(dataBytes) == 0 {
		return "", "", "", false
	}
	nonZero := false
	for _, b := range dataBytes {
		if b != 0 {
			nonZero = true
			break
		}
	}
	if !nonZero {
		return "", "", "", false
	}
	fromAddr, ok = decodeTopicAddress(log.Topics[1])
	if !ok {
		return "", "", "", false
	}
	toAddr, ok = decodeTopicAddress(log.Topics[2])
	if !ok {
		return "", "", "", false
	}
	tokenAddr, ok = decodeContractAddress(log.Address)
	if !ok {
		return "", "", "", false
	}
	return fromAddr, toAddr, tokenAddr, true
}

func calledContractAddress(tx types.Transaction, fallback string) string {
	if len(tx.RawData.Contract) == 0 {
		return fallback
	}
	hexAddress, ok := tx.RawData.Contract[0].Parameter.Value["contract_address"].(string)
	if !ok || hexAddress == "" {
		return fallback
	}
	address := common.EncodeToBase58(hexAddress)
	if address == "" {
		return fallback
	}
	return address
}

func convertTransferData(owner, data string) (*transferData, bool) {
	var t transferData

	if len(data) >= 8+64*2 && strings.HasPrefix(data, "a9059cbb") {
		t.From = owner
		t.To = common.EncodeToBase58(data[8+24 : 8+64])
		t.Amount = modeltypes.NewBigInt(common.ConvertHexToBigInt(data[8+64 : 8+64*2]))
		return &t, true
	} else if len(data) >= 8+64*3 && strings.HasPrefix(data, "23b872dd") {
		t.From = common.EncodeToBase58(data[8+24 : 8+64])
		t.To = common.EncodeToBase58(data[8+24+64 : 8+64*2])
		t.Amount = modeltypes.NewBigInt(common.ConvertHexToBigInt(data[8+64*2 : 8+64*3]))
		return &t, true
	}
	return nil, false
}
