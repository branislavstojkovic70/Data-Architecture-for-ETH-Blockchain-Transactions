// ethcsv - preuzima Ethereum transakcije direktno sa JSON-RPC endpointa i
// upisuje ih u CSV dok fajl ne dostigne zadatu velicinu.
//
// Primer:
//   go run . -rpc https://ethereum-rpc.publicnode.com -size-mb 2048 -out eth_tx.csv
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math/big"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// ---------- JSON-RPC tipovi ----------

type rpcReq struct {
	JSONRPC string        `json:"jsonrpc"`
	ID      int           `json:"id"`
	Method  string        `json:"method"`
	Params  []interface{} `json:"params"`
}

type rpcErr struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type rpcResp struct {
	ID     int             `json:"id"`
	Result json.RawMessage `json:"result"`
	Error  *rpcErr         `json:"error"`
}

type Tx struct {
	Hash                 string  `json:"hash"`
	From                 string  `json:"from"`
	To                   *string `json:"to"`
	Value                string  `json:"value"`
	Gas                  string  `json:"gas"`
	GasPrice             string  `json:"gasPrice"`
	MaxFeePerGas         string  `json:"maxFeePerGas"`
	MaxPriorityFeePerGas string  `json:"maxPriorityFeePerGas"`
	Nonce                string  `json:"nonce"`
	Input                string  `json:"input"`
	TransactionIndex     string  `json:"transactionIndex"`
	Type                 string  `json:"type"`
}

type Block struct {
	Number        string `json:"number"`
	Hash          string `json:"hash"`
	Timestamp     string `json:"timestamp"`
	Miner         string `json:"miner"`
	BaseFeePerGas string `json:"baseFeePerGas"`
	GasUsed       string `json:"gasUsed"`
	Transactions  []Tx   `json:"transactions"`
}

type Receipt struct {
	TransactionHash   string  `json:"transactionHash"`
	GasUsed           string  `json:"gasUsed"`
	EffectiveGasPrice string  `json:"effectiveGasPrice"`
	Status            string  `json:"status"`
	ContractAddress   *string `json:"contractAddress"`
}

// ---------- RPC klijent ----------

type Client struct {
	url  string
	http *http.Client
}

var errRetry = errors.New("retryable")

func (c *Client) batch(ctx context.Context, reqs []rpcReq) ([]rpcResp, error) {
	body, _ := json.Marshal(reqs)
	req, err := http.NewRequestWithContext(ctx, "POST", c.url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errRetry, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errRetry, err)
	}
	if resp.StatusCode == 429 || resp.StatusCode >= 500 {
		return nil, fmt.Errorf("%w: HTTP %d", errRetry, resp.StatusCode)
	}
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, truncate(string(data), 300))
	}
	var out []rpcResp
	if err := json.Unmarshal(data, &out); err != nil {
		// neki nodovi vrate jedan objekat sa greskom umesto niza
		var single rpcResp
		if json.Unmarshal(data, &single) == nil && single.Error != nil {
			return nil, fmt.Errorf("%w: rpc error %d: %s", errRetry, single.Error.Code, single.Error.Message)
		}
		return nil, fmt.Errorf("%w: los odgovor: %s", errRetry, truncate(string(data), 300))
	}
	return out, nil
}

func (c *Client) withRetry(ctx context.Context, reqs []rpcReq) ([]rpcResp, error) {
	backoff := time.Second
	var lastErr error
	for attempt := 0; attempt < 10; attempt++ {
		out, err := c.batch(ctx, reqs)
		if err == nil {
			// proveri greske po stavkama
			bad := ""
			for _, r := range out {
				if r.Error != nil {
					bad = fmt.Sprintf("rpc error %d: %s", r.Error.Code, r.Error.Message)
					break
				}
			}
			if bad == "" && len(out) == len(reqs) {
				return out, nil
			}
			if bad == "" {
				bad = fmt.Sprintf("dobijeno %d odgovora umesto %d", len(out), len(reqs))
			}
			err = fmt.Errorf("%w: %s", errRetry, bad)
		}
		lastErr = err
		if !errors.Is(err, errRetry) {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(backoff):
		}
		if backoff < 30*time.Second {
			backoff *= 2
		}
	}
	return nil, fmt.Errorf("odustajem posle 10 pokusaja: %v", lastErr)
}

func (c *Client) latestBlock(ctx context.Context) (uint64, error) {
	out, err := c.withRetry(ctx, []rpcReq{{JSONRPC: "2.0", ID: 0, Method: "eth_blockNumber", Params: []interface{}{}}})
	if err != nil {
		return 0, err
	}
	var hex string
	if err := json.Unmarshal(out[0].Result, &hex); err != nil {
		return 0, err
	}
	return strconv.ParseUint(strings.TrimPrefix(hex, "0x"), 16, 64)
}

type blockData struct {
	block    *Block
	receipts map[string]*Receipt
}

// errIncomplete: cvor je odgovorio bez greske, ali fale receipts (npr. eth_getBlockReceipts vrati null na
// preopterecenom javnom cvoru). Takvi redovi bi imali prazne gas_used/status, pa se batch ponavlja.
var errIncomplete = errors.New("nepotpuni receipts")

func (c *Client) fetch(ctx context.Context, nums []uint64, withReceipts bool) ([]blockData, error) {
	backoff := time.Second
	for attempt := 1; ; attempt++ {
		res, err := c.fetchOnce(ctx, nums, withReceipts)
		if err == nil {
			return res, nil
		}
		if !errors.Is(err, errIncomplete) || attempt == 6 {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(backoff):
		}
		backoff *= 2
	}
}

func (c *Client) fetchOnce(ctx context.Context, nums []uint64, withReceipts bool) ([]blockData, error) {
	var reqs []rpcReq
	for i, n := range nums {
		tag := "0x" + strconv.FormatUint(n, 16)
		reqs = append(reqs, rpcReq{"2.0", i, "eth_getBlockByNumber", []interface{}{tag, true}})
		if withReceipts {
			reqs = append(reqs, rpcReq{"2.0", len(nums) + i, "eth_getBlockReceipts", []interface{}{tag}})
		}
	}
	out, err := c.withRetry(ctx, reqs)
	if err != nil {
		return nil, err
	}
	res := make([]blockData, len(nums))
	for _, r := range out {
		switch {
		case r.ID < len(nums):
			if string(r.Result) == "null" || len(r.Result) == 0 {
				continue // blok jos ne postoji: ostaje nil i prijavljuje se ispod
			}
			var b Block
			if err := json.Unmarshal(r.Result, &b); err != nil {
				return nil, fmt.Errorf("parsiranje bloka: %v", err)
			}
			res[r.ID].block = &b
		default:
			var rs []Receipt
			if err := json.Unmarshal(r.Result, &rs); err != nil {
				return nil, fmt.Errorf("parsiranje receipts: %v", err)
			}
			m := make(map[string]*Receipt, len(rs))
			for i := range rs {
				m[rs[i].TransactionHash] = &rs[i]
			}
			res[r.ID-len(nums)].receipts = m
		}
	}
	for i := range res {
		if res[i].block == nil {
			return nil, fmt.Errorf("blok %d nije vracen (null)", nums[i])
		}
		if withReceipts {
			for _, tx := range res[i].block.Transactions {
				if res[i].receipts[tx.Hash] == nil {
					return nil, fmt.Errorf("%w: blok %d, tx %s", errIncomplete, nums[i], tx.Hash)
				}
			}
		}
	}
	return res, nil
}

// ---------- pomocne funkcije ----------

func hexToDec(h string) string {
	if h == "" {
		return ""
	}
	n, ok := new(big.Int).SetString(strings.TrimPrefix(h, "0x"), 16)
	if !ok {
		return ""
	}
	return n.String()
}

var weiPerEth = new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(18), nil))

func weiToEth(h string) string {
	n, ok := new(big.Int).SetString(strings.TrimPrefix(h, "0x"), 16)
	if !ok {
		return ""
	}
	s := new(big.Rat).Quo(new(big.Rat).SetInt(n), weiPerEth).FloatString(18)
	s = strings.TrimRight(s, "0")
	return strings.TrimSuffix(s, ".")
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

// ---------- main ----------

func main() {
	rpcURL := flag.String("rpc", "https://ethereum-rpc.publicnode.com", "Ethereum JSON-RPC URL")
	out := flag.String("out", "eth_transactions.csv", "izlazni CSV fajl")
	sizeMB := flag.Int64("size-mb", 2048, "stani kad CSV dostigne ovoliko MB")
	endBlock := flag.Uint64("end", 0, "blok od kog se krece unazad (0 = najnoviji)")
	startBlock := flag.Uint64("start", 0, "najstariji blok (ne ide ispod ovoga)")
	workers := flag.Int("workers", 4, "broj paralelnih zahteva")
	batchSize := flag.Int("batch", 10, "broj blokova po jednom RPC batch zahtevu")
	receipts := flag.Bool("receipts", true, "dodaj gas_used, status, effective_gas_price (eth_getBlockReceipts)")
	fullInput := flag.Bool("full-input", false, "upisi ceo input (calldata) - fajl raste mnogo brze")
	flag.Parse()

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithCancel(sigCtx)
	defer cancel()

	client := &Client{url: *rpcURL, http: &http.Client{Timeout: 60 * time.Second}}

	end := *endBlock
	if end == 0 {
		latest, err := client.latestBlock(ctx)
		if err != nil {
			log.Fatalf("ne mogu da dobijem poslednji blok: %v", err)
		}
		end = latest
	}
	log.Printf("RPC: %s | krecem od bloka %d unazad | cilj: %d MB", *rpcURL, end, *sizeMB)

	f, err := os.Create(*out)
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()
	bw := bufio.NewWriterSize(f, 4<<20)
	cw := &countingWriter{w: bw}
	w := csv.NewWriter(cw)

	header := []string{
		"block_number", "block_hash", "block_timestamp", "block_time_utc", "miner", "base_fee_per_gas",
		"tx_hash", "tx_index", "from_address", "to_address", "value_wei", "value_eth",
		"gas_limit", "gas_price", "max_fee_per_gas", "max_priority_fee_per_gas",
		"nonce", "tx_type", "input_method_id", "input_size_bytes",
	}
	if *receipts {
		header = append(header, "gas_used", "effective_gas_price", "status", "contract_address")
	}
	if *fullInput {
		header = append(header, "input")
	}
	w.Write(header)

	// generator poslova: grupe blokova unazad od "end"
	jobs := make(chan []uint64)
	go func() {
		defer close(jobs)
		b := int64(end)
		for b >= int64(*startBlock) {
			var nums []uint64
			for i := 0; i < *batchSize && b >= int64(*startBlock); i++ {
				nums = append(nums, uint64(b))
				b--
			}
			select {
			case jobs <- nums:
			case <-ctx.Done():
				return
			}
		}
	}()

	results := make(chan []blockData, *workers*2)
	var wg sync.WaitGroup
	var fatal atomic.Value
	for i := 0; i < *workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for nums := range jobs {
				data, err := client.fetch(ctx, nums, *receipts)
				if err != nil {
					if ctx.Err() == nil {
						fatal.Store(err)
						cancel()
					}
					return
				}
				select {
				case results <- data:
				case <-ctx.Done():
					return
				}
			}
		}()
	}
	go func() { wg.Wait(); close(results) }()

	target := *sizeMB << 20
	var txCount, blockCount int64
	minBlock := end
	start := time.Now()
	lastLog := time.Now()
	done := false

	for batch := range results {
		if done {
			continue // samo prazni kanal
		}
		for _, bd := range batch {
			b := bd.block
			bn := hexToDec(b.Number)
			ts := hexToDec(b.Timestamp)
			tsInt, _ := strconv.ParseInt(ts, 10, 64)
			utc := time.Unix(tsInt, 0).UTC().Format("2006-01-02 15:04:05")
			baseFee := hexToDec(b.BaseFeePerGas)
			for _, tx := range b.Transactions {
				to := ""
				if tx.To != nil {
					to = *tx.To
				}
				input := strings.TrimPrefix(tx.Input, "0x")
				method := ""
				if len(input) >= 8 {
					method = "0x" + input[:8]
				}
				row := []string{
					bn, b.Hash, ts, utc, b.Miner, baseFee,
					tx.Hash, hexToDec(tx.TransactionIndex), tx.From, to, hexToDec(tx.Value), weiToEth(tx.Value),
					hexToDec(tx.Gas), hexToDec(tx.GasPrice), hexToDec(tx.MaxFeePerGas), hexToDec(tx.MaxPriorityFeePerGas),
					hexToDec(tx.Nonce), hexToDec(tx.Type), method, strconv.Itoa(len(input) / 2),
				}
				if *receipts {
					if r := bd.receipts[tx.Hash]; r != nil {
						ca := ""
						if r.ContractAddress != nil {
							ca = *r.ContractAddress
						}
						row = append(row, hexToDec(r.GasUsed), hexToDec(r.EffectiveGasPrice), hexToDec(r.Status), ca)
					} else {
						row = append(row, "", "", "", "")
					}
				}
				if *fullInput {
					row = append(row, tx.Input)
				}
				w.Write(row)
				txCount++
			}
			blockCount++
			if n, _ := strconv.ParseUint(bn, 10, 64); n < minBlock {
				minBlock = n
			}
		}
		w.Flush()
		if err := w.Error(); err != nil {
			log.Fatalf("greska pri upisu: %v", err)
		}

		if time.Since(lastLog) > 5*time.Second {
			el := time.Since(start).Seconds()
			log.Printf("%.1f MB | %d tx | %d blokova | najstariji blok %d | %.0f tx/s",
				float64(cw.n)/(1<<20), txCount, blockCount, minBlock, float64(txCount)/el)
			lastLog = time.Now()
		}
		if cw.n >= target {
			log.Printf("dostignuta ciljna velicina, zaustavljam...")
			done = true
			cancel()
		}
	}

	w.Flush()
	bw.Flush()
	f.Close()

	// Nezavrsen opseg (greska ili prekid) mora da vrati exit != 0, inace orkestrator
	// prihvata delimican fajl kao uspeh. Dostignut -size-mb je regularan kraj.
	failed := false
	if v := fatal.Load(); v != nil {
		log.Printf("GRESKA: %v", v)
		failed = true
	} else if !done && sigCtx.Err() != nil {
		log.Printf("GRESKA: prekinuto signalom pre kraja opsega")
		failed = true
	} else if want := int64(end) - int64(*startBlock) + 1; !done && want > 0 && blockCount != want {
		log.Printf("GRESKA: preuzeto %d blokova od %d u opsegu %d - %d", blockCount, want, *startBlock, end)
		failed = true
	}
	if failed {
		log.Printf("podaci do sada su sacuvani u %s", *out)
	}
	log.Printf("GOTOVO: %s | %.1f MB | %d transakcija | %d blokova (%d - %d) | %s",
		*out, float64(cw.n)/(1<<20), txCount, blockCount, minBlock, end, time.Since(start).Round(time.Second))
	if failed {
		os.Exit(1)
	}
}
