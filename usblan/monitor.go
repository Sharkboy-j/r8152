package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const eventFile = configDir + "events.json"
const maxEvents = 200
const stallDelay = 10 * time.Second

type networkEvent struct {
	Time                int64
	Port, Factory, Kind string
	Increases           map[string]uint64 `json:",omitempty"`
}

type adapterHealth struct {
	Carrier, Gateway, Stall string
	Counters                map[string]uint64
}

type monitorView struct {
	Time                 int64
	Kernel, Saved, Stale bool
	Health               *adapterHealth
	Events               []networkEvent
}

type networkMonitor struct {
	mu      sync.Mutex
	devices []device
	health  map[string]*adapterHealth
	view    monitorView
}

func (m *networkMonitor) setDevices(devices []device) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.devices = devices
}

func (m *networkMonitor) snapshot(port string) *monitorView {
	m.mu.Lock()
	defer m.mu.Unlock()
	view := m.view
	view.Stale = view.Time == 0 || time.Since(time.UnixMilli(view.Time)) > 10*time.Second
	view.Health = m.health[strings.TrimPrefix(port, "ovs_")]
	return &view
}

type adapterWatch struct {
	device                 device
	last                   *adapterHealth
	carrierChanges         string
	suspect                string
	since, lastTX, timeout time.Time
}

type eventLog struct {
	entries       []networkEvent
	dirty, failed bool
}

func (l *eventLog) add(d device, kind string, increases map[string]uint64) {
	event := networkEvent{Time: time.Now().UnixMilli(), Port: d.Name, Factory: d.Factory, Kind: kind, Increases: increases}
	l.entries = append([]networkEvent{event}, l.entries...)
	if len(l.entries) > maxEvents {
		l.entries = l.entries[:maxEvents]
	}
	l.dirty = true
}

func (l *eventLog) save() {
	if l.dirty == false {
		return
	}
	raw, err := json.Marshal(l.entries)
	if err == nil {
		err = os.WriteFile(eventFile+".new", raw, 0600)
	}
	if err == nil {
		err = os.Rename(eventFile+".new", eventFile)
	}
	if err != nil && l.failed == false {
		log.Printf("Could not save network events: %v", err)
	}
	l.failed = err != nil
	l.dirty = l.failed
}

func (d device) gatewayState() string {
	port := d.networkPort()
	routes, err := run(ip, "-4", "route", "show", "dev", port, "default")
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(routes, "\n") {
		parts := strings.Fields(line)
		if len(parts) < 3 || parts[0] != "default" || parts[1] != "via" || net.ParseIP(parts[2]) == nil {
			continue
		}
		neighbor, err := run(ip, "-4", "neigh", "show", "dev", port, "to", parts[2])
		fields := strings.Fields(neighbor)
		if err == nil && len(fields) > 0 {
			return fields[len(fields)-1]
		}
	}
	return ""
}

var errorCounters = []string{"rtl_tx_errors", "rtl_rx_errors", "rx_missed", "align_errors", "tx_aborted", "tx_underrun", "tx_single_collisions", "tx_multi_collisions", "rx_crc_errors", "tx_errors", "rx_errors", "tx_dropped", "rx_dropped"}

func (d device) healthSample() *adapterHealth {
	path := base + d.Name + "/"
	h := &adapterHealth{Carrier: read(path + "carrier"), Counters: map[string]uint64{}}
	if h.Carrier == "1" {
		h.Gateway = d.gatewayState()
	}
	stats := settings{}
	if read(d.USB+"/power/runtime_status") != "suspended" {
		stats = d.realtek().Stats
	}
	for _, key := range []string{"tx_bytes", "tx_errors", "rx_errors", "rx_crc_errors", "tx_dropped", "rx_dropped"} {
		stats[key] = read(path + "statistics/" + key)
	}
	for key, raw := range stats {
		if count, err := strconv.ParseUint(raw, 10, 64); err == nil {
			h.Counters[key] = count
		}
	}
	return h
}

func (w *adapterWatch) checkTX(now time.Time, h *adapterHealth) string {
	if h.Carrier != "1" || w.last.Carrier != "1" {
		w.lastTX = time.Time{}
		return ""
	}
	prev, cur := w.last.Counters, h.Counters
	tx, hasTX := cur["tx_bytes"]
	before, hadTX := prev["tx_bytes"]
	sending := hasTX && hadTX && tx > before
	if sending {
		w.lastTX = now
	}
	back, valid := cur["tx_back"]
	lastBack, previous := prev["tx_back"]
	if valid && previous && cur["tx_submit"] > back && back == lastBack && cur["tx_submit"] >= prev["tx_submit"] {
		return "queue"
	}
	packets, valid := cur["rtl_tx_packets"]
	lastPackets, previous := prev["rtl_tx_packets"]
	if sending && valid && previous && packets == lastPackets {
		return "packets"
	}
	if (h.Gateway == "FAILED" || h.Gateway == "INCOMPLETE") && (now.Sub(w.lastTX) < 30*time.Second || w.last.Stall == "gateway") {
		return "gateway"
	}
	return ""
}

func (w *adapterWatch) sample(now time.Time, events *eventLog) *adapterHealth {
	d := w.device
	h := d.healthSample()
	changes := read(base + d.Name + "/carrier_changes")
	if d.present() == false {
		return nil
	}
	if w.last != nil {
		if w.last.Carrier != h.Carrier && h.Carrier != "" && w.last.Carrier != "" {
			if h.Carrier == "1" {
				events.add(d, "linkUp", nil)
			} else {
				events.add(d, "linkDown", nil)
			}
		} else if changes != "" && w.carrierChanges != "" && changes != w.carrierChanges {
			events.add(d, "linkChange", nil)
		}
		increases := map[string]uint64{}
		for _, key := range errorCounters {
			if before, ok := w.last.Counters[key]; ok && h.Counters[key] > before {
				increases[key] = h.Counters[key] - before
			}
		}
		if len(increases) > 0 {
			events.add(d, "errors", increases)
		}
		reason := w.checkTX(now, h)
		if reason != w.suspect {
			w.suspect, w.since = reason, now
		}
		if reason != "" && now.Sub(w.since) >= stallDelay {
			h.Stall = reason
		}
		if w.last.Stall != "" && h.Carrier == "1" && h.Stall == "" {
			_, hasPackets := h.Counters["rtl_tx_packets"]
			if reason != "" || hasPackets == false || (w.last.Stall == "gateway" && h.Gateway == "") {
				h.Stall = w.last.Stall
			}
		}
		if h.Stall != w.last.Stall {
			if h.Stall != "" {
				events.add(d, h.Stall, nil)
			} else if h.Carrier == "1" && reason == "" {
				events.add(d, "cleared", nil)
			}
		}
	}
	w.last, w.carrierChanges = h, changes
	return h
}

func (w *adapterWatch) kernelEvent(message string, events *eventLog) {
	d := w.device
	usb := filepath.Base(d.USB)
	if strings.HasPrefix(message, "usb "+usb+": reset ") && strings.Contains(message, "USB device") {
		events.add(d, "reset", nil)
		w.last = nil
		w.suspect = ""
		w.lastTX = time.Time{}
	}
	if strings.Contains(message, "NETDEV WATCHDOG: "+d.Name+" (r8152)") ||
		(strings.HasPrefix(message, "r8152 "+usb+":") && strings.Contains(message, " "+d.Name+": Tx timeout")) {
		if time.Since(w.timeout) > time.Second {
			events.add(d, "timeout", nil)
			w.timeout = time.Now()
		}
	}
}

func readKernel(fd int, watches map[string]*adapterWatch, events *eventLog) error {
	var buf [8192]byte
	for i := 0; i < 512; i++ {
		n, err := syscall.Read(fd, buf[:])
		if err == syscall.EAGAIN {
			return nil
		}
		if err == syscall.EPIPE || err == syscall.EINTR {
			continue
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
		_, message, ok := strings.Cut(string(buf[:n]), ";")
		if ok {
			for _, w := range watches {
				w.kernelEvent(message, events)
			}
		}
	}
	return nil
}

func (m *networkMonitor) collect(ctx context.Context) {
	var events eventLog
	raw, err := os.ReadFile(eventFile)
	if err == nil {
		err = json.Unmarshal(raw, &events.entries)
	}
	if err != nil && errors.Is(err, os.ErrNotExist) == false {
		log.Printf("Could not load network events: %v", err)
		events.failed = true
	}
	fd, err := syscall.Open("/dev/kmsg", syscall.O_RDONLY|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if err == nil {
		defer syscall.Close(fd)
		_, err = syscall.Seek(fd, 0, 2)
	}
	kernel := err == nil
	if err != nil {
		log.Printf("Kernel event monitoring unavailable: %v", err)
	}
	watches := map[string]*adapterWatch{}
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		m.mu.Lock()
		devices := m.devices
		m.mu.Unlock()
		if kernel {
			if err = readKernel(fd, watches, &events); err != nil {
				log.Printf("Kernel event monitoring stopped: %v", err)
				kernel = false
			}
		}
		next := map[string]*adapterWatch{}
		health := map[string]*adapterHealth{}
		for _, d := range devices {
			if ctx.Err() != nil {
				events.save()
				return
			}
			w := watches[d.Index]
			if w == nil || w.device != d {
				w = &adapterWatch{device: d}
			}
			next[d.Index] = w
			health[d.Name] = w.sample(time.Now(), &events)
		}
		for index, w := range watches {
			if next[index] == nil {
				events.add(w.device, "removed", nil)
			}
		}
		watches = next
		events.save()
		m.mu.Lock()
		m.health = health
		m.view = monitorView{Time: time.Now().UnixMilli(), Kernel: kernel, Saved: events.failed == false, Events: events.entries}
		m.mu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
