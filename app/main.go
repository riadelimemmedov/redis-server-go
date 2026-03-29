package main

import (
	"bufio"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"
)

var logger *zap.Logger

// ─── Types ───────────────────────────────────────────────────────────────────

type EntryType string

const (
	StringEntry EntryType = "string"
	ListEntry   EntryType = "list"
	StreamEntry EntryType = "stream"
)

type StreamData struct {
	id     string
	fields map[string]string
}

type StoreEntry struct {
	entryType EntryType
	value     string
	list      []string
	stream    []StreamData
	expiresAt time.Time
}

type Waiter struct {
	key string
	ch  chan string
}

// ─── Globals ─────────────────────────────────────────────────────────────────

var store = make(map[string]StoreEntry)
var mu sync.RWMutex
var waiters = make(map[string][]*Waiter)
var waitersMu sync.Mutex

// ─── Logger ──────────────────────────────────────────────────────────────────

func initLogger() *zap.Logger {
	l, err := zap.NewProduction()
	if err != nil {
		os.Exit(1)
	}
	return l
}

// ─── RESP Formatters ─────────────────────────────────────────────────────────

func writeSimpleString(conn net.Conn, msg string) {
	fmt.Fprintf(conn, "+%s\r\n", msg)
}

func writeBulkString(conn net.Conn, msg string) {
	fmt.Fprintf(conn, "$%d\r\n%s\r\n", len(msg), msg)
}

func writeNullBulkString(conn net.Conn) {
	fmt.Fprintf(conn, "$-1\r\n")
}

func writeNullArray(conn net.Conn) {
	fmt.Fprintf(conn, "*-1\r\n")
}

func writeError(conn net.Conn, msg string) {
	fmt.Fprintf(conn, "-ERR %s\r\n", msg)
}

func writeInteger(conn net.Conn, n int) {
	fmt.Fprintf(conn, ":%d\r\n", n)
}

func writeArray(conn net.Conn, elements []string) {
	fmt.Fprintf(conn, "*%d\r\n", len(elements))
	for _, el := range elements {
		writeBulkString(conn, el)
	}
}

func writeEmptyArray(conn net.Conn) {
	fmt.Fprintf(conn, "*0\r\n")
}

func writeStreamEntries(conn net.Conn, entries []StreamData) {
	fmt.Fprintf(conn, "*%d\r\n", len(entries))
	for _, entry := range entries {
		fmt.Fprintf(conn, "*2\r\n")
		writeBulkString(conn, entry.id)

		fmt.Fprintf(conn, "*%d\r\n", len(entry.fields)*2)
		for k, v := range entry.fields {
			writeBulkString(conn, k)
			writeBulkString(conn, v)
		}
	}
}

func writeXReadResponse(conn net.Conn, keys []string, results [][]StreamData) {
	fmt.Fprintf(conn, "*%d\r\n", len(keys))
	for i, key := range keys {
		fmt.Fprintf(conn, "*2\r\n")
		writeBulkString(conn, key)
		writeStreamEntries(conn, results[i])
	}
}

// ─── Helpers ─────────────────────────────────────────────────────────────────

func resolveIndex(index, length int) int {
	if index < 0 {
		index = length + index
	}
	if index < 0 {
		index = 0
	}
	return index
}

func reverse(elements []string) []string {
	reversed := make([]string, len(elements))
	for i, el := range elements {
		reversed[len(elements)-1-i] = el
	}
	return reversed
}

func notifyWaiter(key string, val string) bool {
	waitersMu.Lock()
	defer waitersMu.Unlock()
	ws, ok := waiters[key]
	if !ok || len(ws) == 0 {
		return false
	}
	waiters[key] = ws[1:]
	ws[0].ch <- val
	return true
}

// ─── Stream Helpers ──────────────────────────────────────────────────────────

func parseID(id string) (int64, int64, error) {
	parts := strings.Split(id, "-")
	if len(parts) != 2 {
		return 0, 0, fmt.Errorf("invalid ID format")
	}
	ms, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("invalid milliseconds")
	}
	seq, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("invalid sequence")
	}
	return ms, seq, nil
}

func isIDGreater(newMS, newSeq, lastMS, lastSeq int64) bool {
	if newMS > lastMS {
		return true
	}
	if newMS == lastMS && newSeq > lastSeq {
		return true
	}
	return false
}

func generateSeq(ms int64, stream []StreamData) int64 {
	if len(stream) == 0 {
		if ms == 0 {
			return 1 // time=0 special case → start at 1
		}
		return 0 // normal → start at 0
	}
	last := stream[len(stream)-1]
	lastMS, lastSeq, _ := parseID(last.id)
	if ms == lastMS {
		return lastSeq + 1 // same time → increment
	}
	if ms == 0 {
		return 1 // time=0 special case
	}
	return 0 // fresh start
}

// ─── RESP Parser ─────────────────────────────────────────────────────────────

func parseRESP(reader *bufio.Reader) ([]string, error) {
	line, err := reader.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimSpace(line)
	if line[0] != '*' {
		return nil, fmt.Errorf("expected array, got %s", line)
	}
	count, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, fmt.Errorf("invalid array count: %s", line)
	}
	args := make([]string, 0, count)
	for i := 0; i < count; i++ {
		line, err := reader.ReadString('\n')
		if err != nil {
			return nil, err
		}
		line = strings.TrimSpace(line)
		if line[0] != '$' {
			return nil, fmt.Errorf("expected bulk string, got %s", line)
		}
		value, err := reader.ReadString('\n')
		if err != nil {
			return nil, err
		}
		args = append(args, strings.TrimSpace(value))
	}
	return args, nil
}

// ─── Connection Handler ───────────────────────────────────────────────────────

func handleConnection(conn net.Conn) {
	defer conn.Close()
	logger.Info("new client connected", zap.String("addr", conn.RemoteAddr().String()))

	reader := bufio.NewReader(conn)
	for {
		args, err := parseRESP(reader)
		if err != nil {
			logger.Info("client disconnected", zap.String("addr", conn.RemoteAddr().String()))
			break
		}
		if len(args) == 0 {
			continue
		}

		command := strings.ToUpper(args[0])

		switch command {
		case "PING":
			writeSimpleString(conn, "PONG")

		case "ECHO":
			if len(args) < 2 {
				writeError(conn, "wrong number of arguments for 'echo' command")
				continue
			}
			writeBulkString(conn, args[1])

		case "SET":
			if len(args) < 3 {
				writeError(conn, "wrong number of arguments for 'set' command")
				continue
			}
			key, value := args[1], args[2]
			entry := StoreEntry{entryType: StringEntry, value: value}
			if len(args) >= 5 {
				option := strings.ToUpper(args[3])
				ttl, err := strconv.Atoi(args[4])
				if err != nil {
					writeError(conn, "invalid expiry time")
					continue
				}
				switch option {
				case "PX":
					entry.expiresAt = time.Now().Add(time.Duration(ttl) * time.Millisecond)
				case "EX":
					entry.expiresAt = time.Now().Add(time.Duration(ttl) * time.Second)
				default:
					writeError(conn, fmt.Sprintf("unknown option '%s'", option))
					continue
				}
			}
			mu.Lock()
			store[key] = entry
			mu.Unlock()
			logger.Info("SET", zap.String("key", key), zap.String("value", value))
			writeSimpleString(conn, "OK")

		case "GET":
			if len(args) < 2 {
				writeError(conn, "wrong number of arguments for 'get' command")
				continue
			}
			key := args[1]
			mu.RLock()
			entry, exists := store[key]
			mu.RUnlock()
			if !exists {
				writeNullBulkString(conn)
				continue
			}
			if entry.entryType != StringEntry {
				writeError(conn, "WRONGTYPE Operation against a key holding the wrong kind of value")
				continue
			}
			if !entry.expiresAt.IsZero() && time.Now().After(entry.expiresAt) {
				mu.Lock()
				delete(store, key)
				mu.Unlock()
				writeNullBulkString(conn)
				continue
			}
			writeBulkString(conn, entry.value)

		case "RPUSH":
			if len(args) < 3 {
				writeError(conn, "wrong number of arguments for 'rpush' command")
				continue
			}
			key := args[1]
			elements := args[2:]
			mu.Lock()
			entry, exists := store[key]
			if !exists {
				entry = StoreEntry{entryType: ListEntry, list: []string{}}
			}
			if entry.entryType != ListEntry {
				mu.Unlock()
				writeError(conn, "WRONGTYPE Operation against a key holding the wrong kind of value")
				continue
			}
			entry.list = append(entry.list, elements...)
			store[key] = entry
			listLen := len(entry.list)
			mu.Unlock()
			notifyWaiter(key, elements[0])
			logger.Info("RPUSH", zap.String("key", key), zap.Int("length", listLen))
			writeInteger(conn, listLen)

		case "LPUSH":
			if len(args) < 3 {
				writeError(conn, "wrong number of arguments for 'lpush' command")
				continue
			}
			key := args[1]
			elements := args[2:]
			mu.Lock()
			entry, exists := store[key]
			if !exists {
				entry = StoreEntry{entryType: ListEntry, list: []string{}}
			}
			if entry.entryType != ListEntry {
				mu.Unlock()
				writeError(conn, "WRONGTYPE Operation against a key holding the wrong kind of value")
				continue
			}
			reversed := reverse(elements)
			entry.list = append(reversed, entry.list...)
			store[key] = entry
			listLen := len(entry.list)
			mu.Unlock()
			notifyWaiter(key, reversed[0])
			logger.Info("LPUSH", zap.String("key", key), zap.Int("length", listLen))
			writeInteger(conn, listLen)

		case "LRANGE":
			if len(args) < 4 {
				writeError(conn, "wrong number of arguments for 'lrange' command")
				continue
			}
			key := args[1]
			start, err := strconv.Atoi(args[2])
			if err != nil {
				writeError(conn, "invalid start index")
				continue
			}
			stop, err := strconv.Atoi(args[3])
			if err != nil {
				writeError(conn, "invalid stop index")
				continue
			}
			mu.RLock()
			entry, exists := store[key]
			mu.RUnlock()
			if !exists {
				writeArray(conn, []string{})
				continue
			}
			if entry.entryType != ListEntry {
				writeError(conn, "WRONGTYPE Operation against a key holding the wrong kind of value")
				continue
			}
			length := len(entry.list)
			start = resolveIndex(start, length)
			stop = resolveIndex(stop, length)
			if start >= length || start > stop {
				writeArray(conn, []string{})
				continue
			}
			if stop >= length {
				stop = length - 1
			}
			writeArray(conn, entry.list[start:stop+1])

		case "LLEN":
			if len(args) < 2 {
				writeError(conn, "wrong number of arguments for 'llen' command")
				continue
			}
			key := args[1]
			mu.RLock()
			entry, exists := store[key]
			mu.RUnlock()
			if !exists {
				writeInteger(conn, 0)
				continue
			}
			if entry.entryType != ListEntry {
				writeError(conn, "WRONGTYPE Operation against a key holding the wrong kind of value")
				continue
			}
			writeInteger(conn, len(entry.list))

		case "LPOP":
			if len(args) < 2 {
				writeError(conn, "wrong number of arguments for 'lpop' command")
				continue
			}
			key := args[1]
			mu.Lock()
			entry, exists := store[key]
			if !exists || entry.entryType != ListEntry || len(entry.list) == 0 {
				mu.Unlock()
				writeNullBulkString(conn)
				continue
			}
			if len(args) == 2 {
				first := entry.list[0]
				entry.list = entry.list[1:]
				store[key] = entry
				mu.Unlock()
				writeBulkString(conn, first)
				continue
			}
			count, err := strconv.Atoi(args[2])
			if err != nil || count < 0 {
				mu.Unlock()
				writeError(conn, "invalid count")
				continue
			}
			if count > len(entry.list) {
				count = len(entry.list)
			}
			popped := entry.list[:count]
			entry.list = entry.list[count:]
			store[key] = entry
			mu.Unlock()
			writeArray(conn, popped)

		case "BLPOP":
			if len(args) < 3 {
				writeError(conn, "wrong number of arguments for 'blpop' command")
				continue
			}
			key := args[1]
			timeout, err := strconv.ParseFloat(args[2], 64)
			if err != nil {
				writeError(conn, "invalid timeout")
				continue
			}
			mu.Lock()
			entry, exists := store[key]
			if exists && entry.entryType == ListEntry && len(entry.list) > 0 {
				val := entry.list[0]
				entry.list = entry.list[1:]
				store[key] = entry
				mu.Unlock()
				writeArray(conn, []string{key, val})
				continue
			}
			mu.Unlock()
			waiter := &Waiter{key: key, ch: make(chan string, 1)}
			waitersMu.Lock()
			waiters[key] = append(waiters[key], waiter)
			waitersMu.Unlock()
			if timeout == 0 {
				val := <-waiter.ch
				writeArray(conn, []string{key, val})
			} else {
				duration := time.Duration(timeout * float64(time.Second))
				select {
				case val := <-waiter.ch:
					writeArray(conn, []string{key, val})
				case <-time.After(duration):
					waitersMu.Lock()
					ws := waiters[key]
					for i, w := range ws {
						if w == waiter {
							waiters[key] = append(ws[:i], ws[i+1:]...)
							break
						}
					}
					waitersMu.Unlock()
					writeNullArray(conn)
				}
			}

		case "TYPE":
			if len(args) < 2 {
				writeError(conn, "wrong number of arguments for 'type' command")
				continue
			}
			key := args[1]
			mu.RLock()
			entry, exists := store[key]
			mu.RUnlock()
			if !exists {
				writeSimpleString(conn, "none")
				continue
			}
			switch entry.entryType {
			case StringEntry:
				writeSimpleString(conn, "string")
			case ListEntry:
				writeSimpleString(conn, "list")
			case StreamEntry:
				writeSimpleString(conn, "stream")
			default:
				writeSimpleString(conn, "none")
			}

		case "XADD":
			if len(args) < 4 {
				writeError(conn, "wrong number of arguments for 'xadd' command")
				continue
			}

			key := args[1]
			rawID := args[2]
			fieldArgs := args[3:]

			if len(fieldArgs)%2 != 0 {
				writeError(conn, "wrong number of arguments for 'xadd' command")
				continue
			}

			fields := make(map[string]string)
			for i := 0; i < len(fieldArgs); i += 2 {
				fields[fieldArgs[i]] = fieldArgs[i+1]
			}

			mu.Lock()
			storeEntry, exists := store[key]
			if !exists {
				storeEntry = StoreEntry{
					entryType: StreamEntry,
					stream:    []StreamData{},
				}
			}
			if storeEntry.entryType != StreamEntry {
				mu.Unlock()
				writeError(conn, "WRONGTYPE Operation against a key holding the wrong kind of value")
				continue
			}

			// ── ID resolution ─────────────────────────────
			var id string

			if rawID == "*" {
				// case 1: full auto-generate time + sequence
				ms := time.Now().UnixMilli()
				seq := generateSeq(ms, storeEntry.stream)
				id = fmt.Sprintf("%d-%d", ms, seq)
			} else {
				parts := strings.Split(rawID, "-")
				if len(parts) != 2 {
					mu.Unlock()
					writeError(conn, "invalid ID format")
					continue
				}

				ms, err := strconv.ParseInt(parts[0], 10, 64)
				if err != nil {
					mu.Unlock()
					writeError(conn, "invalid ID format")
					continue
				}

				if parts[1] == "*" {
					// case 2: auto-generate sequence only
					seq := generateSeq(ms, storeEntry.stream)
					id = fmt.Sprintf("%d-%d", ms, seq)
				} else {
					// case 3: explicit ID → validate
					id = rawID
					newMS, newSeq, err := parseID(id)
					if err != nil {
						mu.Unlock()
						writeError(conn, "invalid ID format")
						continue
					}
					if newMS == 0 && newSeq == 0 {
						mu.Unlock()
						writeError(conn, "The ID specified in XADD must be greater than 0-0")
						continue
					}
					if len(storeEntry.stream) > 0 {
						last := storeEntry.stream[len(storeEntry.stream)-1]
						lastMS, lastSeq, _ := parseID(last.id)
						if !isIDGreater(newMS, newSeq, lastMS, lastSeq) {
							mu.Unlock()
							writeError(conn, "The ID specified in XADD is equal or smaller than the target stream top item")
							continue
						}
					}
				}
			}
			// ── end ID resolution ──────────────────────────

			storeEntry.stream = append(storeEntry.stream, StreamData{
				id:     id,
				fields: fields,
			})
			store[key] = storeEntry
			mu.Unlock()

			logger.Info("XADD",
				zap.String("key", key),
				zap.String("id", id),
				zap.Int("fields", len(fields)),
			)
			writeBulkString(conn, id)

		case "XRANGE":
			if len(args) < 4 {
				writeError(conn, "wrong number of arguments for 'xrange' command")
				continue
			}

			key := args[1]
			start := args[2]
			end := args[3]

			if start == "-" {
				start = "0-0"
			}

			if end == "+" {
				end = "9999999999999-9999999999999"
			}

			if !strings.Contains(start, "-") {
				start = start + "-0"
			}

			if !strings.Contains(end, "-") {
				end = end + "-9999999999999"
			}

			mu.RLock()
			storeEntry, exists := store[key]
			mu.RUnlock()

			if !exists || storeEntry.entryType != StreamEntry {
				writeEmptyArray(conn)
				continue
			}

			var results []StreamData
			for _, entry := range storeEntry.stream {
				startMS, startSeq, _ := parseID(start)
				endMS, endSeq, _ := parseID(end)
				entryMS, entrySeq, _ := parseID(entry.id)

				afterStart := entryMS > startMS || (entryMS == startMS && entrySeq >= startSeq)
				beforeEnd := entryMS < endMS || (entryMS == endMS && entrySeq <= endSeq)

				if afterStart && beforeEnd {
					results = append(results, entry)
				}
			}
			writeStreamEntries(conn, results)
			logger.Info("XRANGE",
				zap.String("key", key),
				zap.Int("results", len(results)),
			)
		case "XREAD":
			if len(args) < 4 {
				writeError(conn, "wrong number of arguments for 'xread' command")
				continue
			}

			if strings.ToUpper(args[1]) != "STREAMS" {
				writeError(conn, "syntax error")
				continue
			}

			remaining := args[2:]
			if len(remaining)%2 != 0 {
				writeError(conn, "syntax error")
				continue
			}

			half := len(remaining) / 2
			keys := remaining[:half]
			ids := remaining[half:]

			// collect results per stream
			var streamResults [][]StreamData
			hasResults := false

			mu.RLock()
			for i, key := range keys {
				id := ids[i]

				if !strings.Contains(id, "-") {
					id = id + "-0"
					continue
				}

				idMS, idSeq, _ := parseID(id)

				storeEntry, exists := store[key]
				if !exists || storeEntry.entryType != StreamEntry {
					streamResults = append(streamResults, []StreamData{})
					continue
				}

				// collect entries strictly greater than id
				var result []StreamData
				for _, entry := range storeEntry.stream {
					entryMS, entrySeq, _ := parseID(entry.id)
					isGreater := entryMS > idMS || (entryMS == idMS || entrySeq > idSeq)
					if isGreater {
						result = append(result, entry)
					}
				}

				if len(result) > 0 {
					hasResults = true
				}

				streamResults = append(streamResults, result)
			}

			mu.RUnlock()

			if !hasResults {
				writeNullArray(conn)
			}

			writeXReadResponse(conn, keys, streamResults)
			logger.Info("XREAD",
				zap.Strings("keys", keys),
				zap.Int("streams", len(keys)),
			)

		default:
			writeError(conn, fmt.Sprintf("unknown command '%s'", command))
		}
	}
}

// ─── Main ─────────────────────────────────────────────────────────────────────

func main() {
	logger = initLogger()
	defer logger.Sync()

	logger.Info("starting redis server on port 6379")

	l, err := net.Listen("tcp", "0.0.0.0:6379")
	if err != nil {
		logger.Fatal("failed to bind to port 6379", zap.Error(err))
	}

	for {
		conn, err := l.Accept()
		if err != nil {
			logger.Error("error accepting connection", zap.Error(err))
			continue
		}
		go handleConnection(conn)
	}
}
