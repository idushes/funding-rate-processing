package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	"github.com/nats-io/nats.go"
)

// --- Config ---

type Config struct {
	NATSURLs       string
	SubjectPattern string
	ConsumerName   string
	ConsumerStream string
	KVBucketName   string
}

func LoadConfig() *Config {
	_ = godotenv.Load()
	return &Config{
		NATSURLs:       getEnv("NATS_URLS", "nats://localhost:4222"),
		SubjectPattern: getEnv("STREAM_SUBJECT_PATTERN", "funding.*.*.rate"),
		ConsumerName:   getEnv("CONSUMER_NAME", ""),
		ConsumerStream: getEnv("CONSUMER_STREAM", ""),
		KVBucketName:   getEnv("KV_BUCKET_NAME", "funding-rate-aggregates"),
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

// --- Models ---

type FundingRateMessage struct {
	Exchange    string    `json:"-"`
	Symbol      string    `json:"-"`
	Rate        float64   `json:"rate"`
	IntervalSec int64     `json:"interval_sec"`
	FundingTime int64     `json:"funding_time"`
	Ts          int64     `json:"ts"`
	Timestamp   time.Time `json:"-"`
}

type FundingRateDataPoint struct {
	Rate      float64   `json:"rate"`
	Timestamp time.Time `json:"timestamp"`
}

type PeriodAverage struct {
	Average    float64   `json:"average"`
	Count      int       `json:"count"`
	LastUpdate time.Time `json:"last_update"`
}

type FundingRateAggregated struct {
	Exchange    string                   `json:"exchange"`
	Symbol      string                   `json:"symbol"`
	Averages    map[string]PeriodAverage `json:"averages"`
	DataPoints  []FundingRateDataPoint   `json:"data_points"`
	LastUpdated time.Time                `json:"last_updated"`
}

func NewFundingRateAggregated(exchange, symbol string) *FundingRateAggregated {
	return &FundingRateAggregated{
		Exchange: exchange,
		Symbol:   symbol,
		Averages: map[string]PeriodAverage{
			"8h": {}, "24h": {}, "3d": {}, "7d": {}, "15d": {}, "30d": {},
		},
		DataPoints:  make([]FundingRateDataPoint, 0),
		LastUpdated: time.Now(),
	}
}

var periodDurations = map[string]time.Duration{
	"8h":  8 * time.Hour,
	"24h": 24 * time.Hour,
	"3d":  3 * 24 * time.Hour,
	"7d":  7 * 24 * time.Hour,
	"15d": 15 * 24 * time.Hour,
	"30d": 30 * 24 * time.Hour,
}

var supportedPeriods = []string{"8h", "24h", "3d", "7d", "15d", "30d"}

// --- Aggregation Logic ---

func aggregateFundingRate(current *FundingRateAggregated, message FundingRateMessage, now time.Time) (*FundingRateAggregated, error) {
	if current == nil {
		return nil, fmt.Errorf("current aggregated data cannot be nil")
	}
	if message.Exchange == "" || message.Symbol == "" {
		return nil, fmt.Errorf("exchange and symbol cannot be empty")
	}
	if message.Exchange != current.Exchange || message.Symbol != current.Symbol {
		return nil, fmt.Errorf("message exchange/symbol (%s/%s) does not match aggregated data (%s/%s)",
			message.Exchange, message.Symbol, current.Exchange, current.Symbol)
	}

	updated := &FundingRateAggregated{
		Exchange:    current.Exchange,
		Symbol:      current.Symbol,
		Averages:    make(map[string]PeriodAverage),
		DataPoints:  make([]FundingRateDataPoint, 0, len(current.DataPoints)+1),
		LastUpdated: now,
	}

	for period, avg := range current.Averages {
		updated.Averages[period] = PeriodAverage{
			Average: avg.Average, Count: avg.Count, LastUpdate: avg.LastUpdate,
		}
	}

	updated.DataPoints = append(updated.DataPoints, current.DataPoints...)
	updated.DataPoints = append(updated.DataPoints, FundingRateDataPoint{
		Rate: message.Rate, Timestamp: message.Timestamp,
	})

	// Clean up old data points (keep only last 30 days + 1h buffer)
	cutoffTime := now.Add(-(30*24*time.Hour + 1*time.Hour))
	filtered := make([]FundingRateDataPoint, 0)
	for _, point := range updated.DataPoints {
		if point.Timestamp.After(cutoffTime) {
			filtered = append(filtered, point)
		}
	}
	updated.DataPoints = filtered

	sort.Slice(updated.DataPoints, func(i, j int) bool {
		return updated.DataPoints[i].Timestamp.Before(updated.DataPoints[j].Timestamp)
	})

	// Recalculate averages for all periods
	for _, period := range supportedPeriods {
		duration := periodDurations[period]
		periodCutoff := now.Add(-duration)

		var sum float64
		var count int
		for _, point := range updated.DataPoints {
			if !point.Timestamp.Before(periodCutoff) {
				sum += point.Rate
				count++
			}
		}

		avg := 0.0
		if count > 0 {
			avg = sum / float64(count)
		}
		updated.Averages[period] = PeriodAverage{
			Average: avg, Count: count, LastUpdate: now,
		}
	}

	return updated, nil
}

// --- KV Key Helpers ---

func buildKVKeyCandidates(exchange, symbol string) ([]string, error) {
	if exchange == "" || symbol == "" {
		return nil, fmt.Errorf("exchange and symbol must be non-empty")
	}

	candidates := make([]string, 0, 3)

	rawColon := fmt.Sprintf("%s:%s", exchange, symbol)
	if isValidKVKey(rawColon) {
		candidates = append(candidates, rawColon)
	}

	rawDot := fmt.Sprintf("%s.%s", exchange, symbol)
	if isValidKVKey(rawDot) {
		if len(candidates) == 0 || candidates[0] != rawDot {
			candidates = append(candidates, rawDot)
		}
	}

	if len(candidates) == 0 {
		encodedExchange := base64.RawURLEncoding.EncodeToString([]byte(exchange))
		encodedSymbol := base64.RawURLEncoding.EncodeToString([]byte(symbol))
		encoded := fmt.Sprintf("%s.%s", encodedExchange, encodedSymbol)
		if !isValidKVKey(encoded) {
			return nil, fmt.Errorf("encoded key is still invalid")
		}
		candidates = append(candidates, encoded)
	}

	return candidates, nil
}

func isValidKVKey(key string) bool {
	if key == "" {
		return false
	}
	if strings.ContainsAny(key, " \t\r\n") {
		return false
	}
	parts := strings.Split(key, ".")
	for _, part := range parts {
		if part == "" {
			return false
		}
		for _, r := range part {
			if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
				continue
			}
			return false
		}
	}
	return true
}

// --- Service ---

type FundingRateService struct {
	config *Config
	nc     *nats.Conn
	js     nats.JetStreamContext
	kv     nats.KeyValue
}

func NewFundingRateService(cfg *Config) *FundingRateService {
	return &FundingRateService{config: cfg}
}

func (s *FundingRateService) Connect() error {
	nc, err := nats.Connect(s.config.NATSURLs)
	if err != nil {
		return fmt.Errorf("failed to connect to NATS: %w", err)
	}
	s.nc = nc

	js, err := nc.JetStream()
	if err != nil {
		return fmt.Errorf("failed to create JetStream context: %w", err)
	}
	s.js = js

	kv, err := js.CreateKeyValue(&nats.KeyValueConfig{
		Bucket: s.config.KVBucketName,
	})
	if err != nil {
		return fmt.Errorf("failed to create/get KV bucket: %w", err)
	}
	s.kv = kv

	log.Printf("Connected to NATS and initialized KV bucket: %s", s.config.KVBucketName)
	return nil
}

func (s *FundingRateService) Start(ctx context.Context) error {
	if s.config.ConsumerName != "" {
		info, err := s.js.ConsumerInfo(s.config.ConsumerStream, s.config.ConsumerName)
		if err != nil {
			return fmt.Errorf("failed to bind consumer %q on stream %q: %w", s.config.ConsumerName, s.config.ConsumerStream, err)
		}

		subject := s.config.SubjectPattern
		if info.Config.FilterSubject != "" && info.Config.FilterSubject != subject {
			log.Printf("Consumer filter subject mismatch: consumer=%q stream=%q filter=%q requested=%q (using consumer filter)",
				s.config.ConsumerName, s.config.ConsumerStream, info.Config.FilterSubject, subject)
			subject = info.Config.FilterSubject
		}

		return s.startPullConsumer(ctx, subject)
	}

	subOpts := []nats.SubOpt{
		nats.DeliverLast(),
		nats.AckExplicit(),
	}
	sub, err := s.js.Subscribe(s.config.SubjectPattern, s.handleMessage, subOpts...)
	if err != nil {
		return fmt.Errorf("failed to subscribe to stream: %w", err)
	}
	defer sub.Unsubscribe()

	log.Printf("Subscribed to funding rate streams with pattern: %s", s.config.SubjectPattern)
	<-ctx.Done()
	log.Println("Funding rate service stopped")
	return nil
}

func (s *FundingRateService) startPullConsumer(ctx context.Context, subject string) error {
	sub, err := s.js.PullSubscribe(
		subject,
		s.config.ConsumerName,
		nats.Bind(s.config.ConsumerStream, s.config.ConsumerName),
	)
	if err != nil {
		return fmt.Errorf("failed to pull subscribe: %w", err)
	}
	defer sub.Unsubscribe()

	log.Printf("Pull subscribed to %s with consumer %s on stream %s", subject, s.config.ConsumerName, s.config.ConsumerStream)

	for {
		select {
		case <-ctx.Done():
			log.Println("Funding rate service stopped")
			return nil
		default:
		}

		msgs, err := sub.Fetch(10, nats.MaxWait(2*time.Second))
		if err != nil && err != nats.ErrTimeout {
			return fmt.Errorf("pull fetch failed: %w", err)
		}
		for _, msg := range msgs {
			s.handleMessage(msg)
		}
	}
}

func (s *FundingRateService) handleMessage(msg *nats.Msg) {
	subjectParts := strings.Split(msg.Subject, ".")
	if len(subjectParts) != 4 || subjectParts[0] != "funding" || subjectParts[3] != "rate" {
		log.Printf("Invalid subject format: %s", msg.Subject)
		msg.Ack()
		return
	}

	exchange := subjectParts[1]
	symbol := subjectParts[2]

	var fundingMsg FundingRateMessage
	if err := json.Unmarshal(msg.Data, &fundingMsg); err != nil {
		log.Printf("Failed to unmarshal funding rate message: %v", err)
		msg.Ack()
		return
	}

	fundingMsg.Exchange = exchange
	fundingMsg.Symbol = symbol

	if fundingMsg.Ts > 0 {
		fundingMsg.Timestamp = time.Unix(fundingMsg.Ts, 0)
	} else {
		log.Printf("Invalid funding rate message: invalid timestamp %d", fundingMsg.Ts)
		msg.Ack()
		return
	}

	log.Printf("Processing funding rate: %s/%s = %.8f at %v", exchange, symbol, fundingMsg.Rate, fundingMsg.Timestamp)

	if err := s.processMessage(fundingMsg); err != nil {
		log.Printf("Failed to process funding rate message: %v", err)
		return
	}

	msg.Ack()
}

func (s *FundingRateService) processMessage(msg FundingRateMessage) error {
	keys, err := buildKVKeyCandidates(msg.Exchange, msg.Symbol)
	if err != nil {
		log.Printf("Invalid KV key candidates for exchange=%q symbol=%q: %v", msg.Exchange, msg.Symbol, err)
		return nil
	}

	var (
		key         string
		currentData *FundingRateAggregated
	)

	for _, candidate := range keys {
		entry, err := s.kv.Get(candidate)
		if err != nil {
			if err == nats.ErrKeyNotFound {
				continue
			}
			return fmt.Errorf("failed to get current aggregated data: %w", err)
		}
		var data FundingRateAggregated
		if err := json.Unmarshal(entry.Value(), &data); err != nil {
			return fmt.Errorf("failed to unmarshal aggregated data: %w", err)
		}
		key = candidate
		currentData = &data
		break
	}

	if currentData == nil {
		currentData = NewFundingRateAggregated(msg.Exchange, msg.Symbol)
		key = keys[0]
	}

	if currentData.Exchange == "" || currentData.Symbol == "" || currentData.Averages == nil {
		currentData = NewFundingRateAggregated(msg.Exchange, msg.Symbol)
	}

	updatedData, err := aggregateFundingRate(currentData, msg, time.Now())
	if err != nil {
		return fmt.Errorf("failed to aggregate funding rate: %w", err)
	}

	jsonData, err := json.Marshal(updatedData)
	if err != nil {
		return fmt.Errorf("failed to marshal aggregated data: %w", err)
	}
	if _, err := s.kv.Put(key, jsonData); err != nil {
		return fmt.Errorf("failed to store aggregated data: %w", err)
	}

	log.Printf("Successfully updated aggregated data for %s", key)
	return nil
}

func (s *FundingRateService) Close() {
	if s.nc != nil {
		s.nc.Close()
	}
}

// --- Main ---

func main() {
	cfg := LoadConfig()
	log.Printf("Starting funding-rate-aggregator: NATS=%s, Subject=%s, KV=%s", cfg.NATSURLs, cfg.SubjectPattern, cfg.KVBucketName)

	service := NewFundingRateService(cfg)

	if err := service.Connect(); err != nil {
		log.Fatalf("Failed to connect to NATS: %v", err)
	}
	log.Println("Successfully connected to NATS")

	shutdownChan := make(chan os.Signal, 1)
	signal.Notify(shutdownChan, syscall.SIGINT, syscall.SIGTERM)

	processCtx, processCancel := context.WithCancel(context.Background())
	defer processCancel()

	errChan := make(chan error, 1)
	go func() {
		errChan <- service.Start(processCtx)
	}()

	select {
	case sig := <-shutdownChan:
		log.Printf("Received signal %v, shutting down gracefully...", sig)
	case err := <-errChan:
		log.Printf("Processing error: %v, shutting down...", err)
	}

	processCancel()
	service.Close()
	log.Println("Shutdown complete")
}
