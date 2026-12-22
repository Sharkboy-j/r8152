package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"
	"time"
)

const requestLog = "/run/r8152-control/requests.log"
const requestLimit = 8

type requestTrace struct {
	started                                   time.Time
	action, stage                             string
	auth, connect, service, handler, ipcBytes int64
}

func traceFailure(err error) string {
	switch {
	case os.IsTimeout(err):
		return "timeout"
	case errors.Is(err, os.ErrPermission):
		return "denied"
	case errors.Is(err, os.ErrNotExist):
		return "missing"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "refused"
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, syscall.EPIPE), errors.Is(err, syscall.ECONNRESET):
		return "closed"
	default:
		return "failed"
	}
}

func prepareRequestLog() error {
	file, err := os.OpenFile(requestLog, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer file.Close()
	return file.Chmod(0660)
}

// Записи попадают в заголовок CGI, поэтому разрешены только известные этапы и числа.
var logLine = regexp.MustCompile(`^[0-9]{1,15},(status|stats|monitor|apply|confirm|rollback|forget),(ok|adapter|service-error|encode|(connect|send|receive)-(timeout|denied|missing|refused|closed|failed))(,-?[0-9]{1,12}){9}$`)

func recentRequests(add string) string {
	file, err := os.OpenFile(requestLog, os.O_RDWR, 0)
	if err != nil {
		return "unavailable"
	}
	defer file.Close()
	if syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		return "busy"
	}
	raw, err := io.ReadAll(io.LimitReader(file, 4096))
	if err != nil {
		return "unavailable"
	}
	var records []string
	for _, line := range strings.Split(string(raw), "\n") {
		if logLine.MatchString(line) {
			records = append(records, line)
		}
	}
	if add != "" && logLine.MatchString(add) {
		records = append(records, add)
	}
	if len(records) > requestLimit {
		records = records[len(records)-requestLimit:]
	}
	if add != "" {
		content := strings.Join(records, "\n") + "\n"
		if _, err := file.WriteAt([]byte(content), 0); err != nil || file.Truncate(int64(len(content))) != nil {
			return "unavailable"
		}
	}
	if len(records) == 0 {
		return "empty"
	}
	return strings.Join(records, ";")
}

func writeCGIReply() {
	trace := requestTrace{started: time.Now(), action: "unknown", stage: "privileges", auth: -1, connect: -1, service: -1, handler: -1, ipcBytes: -1}
	response := gateway(&trace)
	body, err := json.Marshal(response)
	if err != nil {
		trace.stage = "encode"
		body = []byte(`{"State":null,"Error":"Could not encode the USB LAN response."}`)
	}
	recent := ""
	if trace.action == "diagnostics" {
		recent = "X-USB-LAN-Recent: " + response.Recent + "\r\n"
	}
	summary := fmt.Sprintf("%d,%s,%s,%d,%d,%d,%d,%d,%d,%d", trace.started.UnixMilli(), trace.action, trace.stage, trace.auth, trace.connect, trace.service, trace.handler, trace.ipcBytes, time.Since(trace.started).Milliseconds(), len(body))
	tokenState := "missing"
	if os.Getenv("HTTP_X_SYNO_TOKEN") != "" {
		tokenState = "present"
	}
	headers := fmt.Sprintf("Content-Type: application/json; charset=utf-8\r\n"+
		"Cache-Control: no-store, no-transform\r\nX-Content-Type-Options: nosniff\r\n"+
		"Content-Length: %d\r\nX-USB-LAN-JSON-Bytes: %d\r\nX-USB-LAN-Trace: %s\r\nX-USB-LAN-Token-State: %s\r\n%s\r\n", len(body), len(body), summary, tokenState, recent)
	// При закрытом канале сохраняем число записанных байтов даже после EPIPE.
	signal.Ignore(syscall.SIGPIPE)
	n, err := fmt.Printf("%s%s", headers, body)
	if err != nil {
		log.Printf("Could not write USB LAN response: %s", traceFailure(err))
	}
	if trace.action == "unknown" || trace.action == "diagnostics" || ((trace.action == "stats" || trace.action == "monitor") && trace.stage == "ok" && err == nil) {
		return
	}
	written := n - len(headers)
	if written < 0 {
		written = 0
	}
	recentRequests(fmt.Sprintf("%s,%d,%d", summary, written, time.Since(trace.started).Milliseconds()))
}
