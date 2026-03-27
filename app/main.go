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

var logger *zap.Logger
var store = make(map[string]StoreEntry)
var mu sync.RWMutex

var waiters = make(map[string][]*Waiter)
var waitersMu sync.Mutex

func initLogger() *zap.Logger {
	l, err := zap.NewProduction()
	if err != nil {
		os.Exit(1)
	}
	return l
}

// RESP response formatters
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

func resolveIndex(index, length int) int {
	if index < 0 {
		index = length + index // convert negative to positive
	}
	if index < 0 {
		index = 0 // still negative means out of range → clamp to 0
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

func generateSeq(ms int64, stream []StreamData) int64 {
	if len(stream) == 0 {
		if ms == 0 {
			return 1
		}
		return 0
	}

	last := stream[len(stream)-1]
	lastMS, lastSeq, _ := parseID(last.id)

	if ms == lastMS {
		return lastSeq + 1
	}

	if ms == 0 {
		return 1
	}
	return 0
}

// parseRESP reads a full RESP command and returns slice of strings
// e.g. ["ECHO", "hey"] or ["PING"]
func parseRESP(reader *bufio.Reader) ([]string, error) {
	// read first line e.g. "*2\r\n"
	line, err := reader.ReadString('\n')
	if err != nil {
		return nil, err
	}

	// must start with * (array)
	line = strings.TrimSpace(line)
	if line[0] != '*' {
		return nil, fmt.Errorf("expected array,got %s", line)
	}

	// how many elements in array
	count, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, fmt.Errorf("invalid array count: %s", line)
	}

	args := make([]string, 0, count)
	for i := 0; i < count; i++ {
		// read bulk string header e.g. "$4\r\n"
		line, err := reader.ReadString('\n')
		if err != nil {
			return nil, err
		}

		line = strings.TrimSpace(line)
		if line[0] != '$' {
			return nil, fmt.Errorf("expected bulk string, got %s", line)
		}

		// read actual value e.g. "ECHO\r\n"
		value, err := reader.ReadString('\n')
		if err != nil {
			return nil, err
		}

		args = append(args, strings.TrimSpace(value))
	}
	return args, nil

}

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
			msg := args[1]
			writeBulkString(conn, msg)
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
			logger.Info("SET", zap.String("key", key), zap.String("value", value), zap.Time("expiresAt", entry.expiresAt))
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
				logger.Info("GET expired key", zap.String("key", key))
				continue
			}
			writeBulkString(conn, entry.value)
			logger.Info("GET", zap.String("key", key), zap.String("value", entry.value))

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
				//create new list
				entry = StoreEntry{
					entryType: ListEntry,
					list:      []string{},
				}
			}

			if entry.entryType != ListEntry {
				mu.Unlock()
				writeError(conn, "WRONGTYPE Operation against a key holding the wrong kind of value")
				continue
			}

			//append all elements to right
			entry.list = append(entry.list, elements...)
			store[key] = entry
			mu.Unlock()

			// notify oldest waiter with first new element
			notifyWaiter(key, elements[0])

			logger.Info("RPUSH", zap.String("key", key), zap.Int("length", len(entry.list)))
			writeInteger(conn, len(entry.list))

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
				entry = StoreEntry{
					entryType: ListEntry,
					list:      []string{},
				}
			}

			if entry.entryType != ListEntry {
				mu.Unlock()
				writeError(conn, "WRONGTYPE Operation against a key holding the wrong kind of value")
				continue
			}

			reversed := reverse(elements)
			entry.list = append(reversed, entry.list...)
			store[key] = entry
			mu.Unlock()
			logger.Info("LPUSH", zap.String("key", key), zap.Int("length", len(entry.list)))
			writeInteger(conn, len(entry.list))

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
				writeError(conn, "invalid end indexs")
				continue
			}

			mu.RLock()
			entry, exists := store[key]
			if !exists {
				mu.RUnlock()
				writeArray(conn, []string{})
				continue
			}

			length := len(entry.list)

			start = resolveIndex(start, length)
			stop = resolveIndex(stop, length)

			if start >= length {
				mu.RUnlock()
				writeArray(conn, []string{})
				continue
			}

			if stop >= length {
				stop = length - 1
			}

			if start > stop {
				mu.RUnlock()
				writeArray(conn, []string{})
				continue
			}

			// slice the list — stop+1 because Go slices are exclusive at end
			result := entry.list[start : stop+1]
			mu.RUnlock()
			writeArray(conn, result)
			logger.Info("LRANGE", zap.String("key", key), zap.Int("start", start), zap.Int("stop", stop))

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
			logger.Info("LLEN", zap.String("key", key), zap.Int("length", len(entry.list)))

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
			}

			if len(args) == 2 {
				first := entry.list[0]
				entry.list = entry.list[1:]
				store[key] = entry
				mu.Unlock()
				logger.Info("LPOP", zap.String("key", key), zap.String("value", first))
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
			logger.Info("LPOP", zap.String("key", key), zap.Int("count", count))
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

			// list has elements → pop immediately
			mu.Lock()
			entry, exists := store[key]
			if exists && entry.entryType == ListEntry && len(entry.list) > 0 {
				val := entry.list[0]
				entry.list = entry.list[1:]
				store[key] = entry
				mu.Unlock()
				writeArray(conn, []string{key, val})
			}
			mu.Unlock()

			// list empty → block and wait
			waiter := &Waiter{key: key, ch: make(chan string, 1)}
			waitersMu.Lock()
			waiters[key] = append(waiters[key], waiter)
			waitersMu.Unlock()

			logger.Info("BLPOP blocking", zap.String("key", key))

			if timeout == 0 {
				//block forever
				val := <-waiter.ch
				writeArray(conn, []string{key, val})
				logger.Info("BLPOP unblocked", zap.String("key", key), zap.String("value", val))
			} else {
				//block with timeout
				duration := time.Duration(timeout * float64(time.Second))
				select {
				case val := <-waiter.ch:
					//element arrived before timeout
					writeArray(conn, []string{key, val})
					logger.Info("BLPOP unblocked", zap.String("key", key), zap.String("value", val))
				case <-time.After(duration):
					//timeout expired, remove waiter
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
					logger.Info("BLPOP timeout", zap.String("key", key))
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
			logger.Info("TYPE", zap.String("key", key), zap.String("type", string(entry.entryType)))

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
				fields[fieldArgs[i]] = fields[fieldArgs[i+1]]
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

			var id string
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
				seq := generateSeq(ms, storeEntry.stream)
				id = fmt.Sprintf("%d-%d", ms, seq)
			} else {
				id = rawID
				newMS, newSeq, err := parseID(id)
				if err != nil {
					writeError(conn, "invalid id format")
					continue
				}

				if newMS == 0 && newSeq == 0 {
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

			// append new entry to stream slice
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

		default:
			writeError(conn, fmt.Sprintf("unknown command '%s'", command))
		}
	}
}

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

//! Client Send to Redis Server
// *2\r\n         → "I'm sending array of 2 elements"
// $4\r\n         → "first element is 4 bytes"
// ECHO\r\n       → "first element value = ECHO"
// $3\r\n         → "second element is 3 bytes"
// hey\r\n        → "second element value = hey"

//!Redis server back to response
// $3\r\n         → "I'm sending bulk string of 3 bytes"
// hey\r\n        → "the value = hey"

// ! Lrange
// *3\r\n       → array of 3 elements
// $1\r\n       → first element 1 byte
// a\r\n
// $1\r\n       → second element 1 byte
// b\r\n
// $1\r\n       → third element 1 byte
// c\r\n
