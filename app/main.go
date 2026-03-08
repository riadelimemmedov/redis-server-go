package main

import (
	"bufio"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"

	"go.uber.org/zap"
)

var logger *zap.Logger

func initLogger() *zap.Logger {
	l, err := zap.NewProduction()
	if err != nil {
		os.Exit(1)
	}
	return l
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
			conn.Write([]byte("+PONG\r\n"))
		case "ECHO":
			if len(args) < 2 {
				conn.Write([]byte("-ERR wrong number of arguments for 'echo' command\r\n"))
				continue
			}
			msg := args[1]
			resp := fmt.Sprintf("$%d\r\n%s\r\n", len(msg), msg)
			conn.Write([]byte(resp))
		default:
			conn.Write([]byte(fmt.Sprintf("-ERR unknown command '%s'\r\n", command)))
		}

		line, err := reader.ReadString('\n')
		if err != nil {
			logger.Info("client disconnected", zap.String("addr", conn.RemoteAddr().String()))
			break
		}
		line = strings.TrimSpace(line)
		if line == "PING" {
			_, err = conn.Write([]byte("+PONG\r\n"))
			if err != nil {
				logger.Error("failed to write response", zap.Error(err))
				break
			}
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
