package main

import (
	"bufio"
	"net"
	"os"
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

func handleConnection(conn net.Conn) {
	defer conn.Close()

	logger.Info("new client connected", zap.String("addr", conn.RemoteAddr().String()))

	reader := bufio.NewReader(conn)
	for {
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
