package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"os/user"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const socket = "/run/r8152-control/control.sock"
const configDir = "/usr/local/etc/usblan/"

type request struct {
	History bool
	Action  string
	Changes settings
	Port    string
	Index   string
}
type reply struct {
	State     *status
	Error     string
	HandlerMS *int64 `json:",omitempty"`
	Recent    string `json:",omitempty"`
}
type controller struct {
	device                device
	saved, undo, proposed settings
	until                 time.Time
	notice, lastPort      string
}

func (s settings) clone() settings {
	result := make(settings, len(s))
	for key, option := range s {
		result[key] = option
	}
	return result
}

func (d device) profilePath() string {
	return configDir + "profile-" + strings.ReplaceAll(d.Factory, ":", "") + ".json"
}

func loadProfile(config string) (settings, error) {
	p := settings{}
	raw, err := os.ReadFile(config)
	if errors.Is(err, os.ErrNotExist) {
		return p, nil
	}
	if err != nil {
		return nil, err
	}
	if err = json.Unmarshal(raw, &p); err != nil || p == nil {
		return nil, errors.New("Could not read the profile.")
	}
	for k, v := range p {
		if err := validate(k, v); err != nil {
			return nil, fmt.Errorf("Invalid profile setting (%s).", k)
		}
	}
	return p, nil
}

func (c *controller) save(p settings) error {
	if !c.device.Persistent {
		c.saved = p
		return nil
	}
	config := c.device.profilePath()
	raw, err := json.MarshalIndent(p, "", "  ")
	if err != nil {
		return err
	}
	if err = os.WriteFile(config+".new", raw, 0600); err != nil {
		return err
	}
	if err = os.Rename(config+".new", config); err != nil {
		return err
	}
	c.saved = p
	return nil
}

func (c *controller) rollback() error {
	if c.undo == nil {
		return nil
	}
	undo := c.undo
	c.undo = nil
	c.proposed = nil
	c.until = time.Time{}
	d := c.device
	var err error
	if !d.present() {
		err = errors.New("A different network port is selected.")
	} else {
		var s status
		s, err = d.info()
		if err == nil {
			// The driver may temporarily hide the original mode when the link goes down.
			for key, previous := range undo {
				if err := validate(key, s.Current[key]); err != nil {
					s.Current[key] = previous
				}
			}
			err = d.apply(undo, s)
		}
	}
	if err != nil {
		c.notice = "Some changes could not be reverted. " + err.Error()
		log.Print(c.notice)
		return err
	}
	c.notice = "Previous settings restored."
	return nil
}

func (r request) device(devices []device) (device, error) {
	for _, d := range devices {
		if r.Port != "" && r.Port != d.Name && r.Port != d.Bridge {
			continue
		}
		if r.Index != "" && d.Index != r.Index {
			continue
		}
		if d.present() {
			return d, nil
		}
	}
	if r.Port != "" {
		return device{}, errors.New("A different network port is selected.")
	}
	return device{}, errors.New("No r8152 adapter found. Check the USB connection and driver.")
}

type manager struct {
	devices     []device
	controllers map[string]*controller
	traffic     trafficHistory
	monitor     networkMonitor
}

func (m *manager) sync() {
	connected := ports()
	unchanged := len(connected) == len(m.devices)
	for i := 0; unchanged && i < len(connected); i++ {
		d, old := connected[i], m.devices[i]
		unchanged = d.Index == old.Index && d.Name == old.Name && d.Bridge == old.Bridge && old.USB != "" && old.Factory != ""
	}
	if unchanged {
		return
	}
	identify(connected)
	active := make(map[string]*controller)
	for _, d := range connected {
		c := m.controllers[d.Index]
		if c == nil || c.device != d {
			if c != nil && c.undo != nil {
				_ = c.rollback()
			}
			c = &controller{device: d, saved: settings{}}
			if d.Persistent {
				saved, err := loadProfile(d.profilePath())
				if err != nil {
					c.notice = err.Error()
				} else {
					c.saved = saved
				}
			}
		}
		active[d.Index] = c
	}
	m.controllers = active
	m.devices = connected
	m.monitor.setDevices(connected)
}

func (m *manager) handle(r request) (*status, error) {
	m.sync()
	if r.Action == "monitor" {
		return &status{Monitor: m.monitor.snapshot(r.Port)}, nil
	}
	d, err := r.device(m.devices)
	if err != nil {
		return nil, err
	}
	if r.Action == "stats" {
		snapshot := d.statistics()
		snapshot.Traffic = m.traffic.snapshot(d)
		return &snapshot, nil
	}
	if r.Action != "status" && (r.Port == "" || r.Index == "") {
		return nil, errors.New("A different network port is selected.")
	}
	s, err := m.controllers[d.Index].handle(r)
	if err != nil {
		return nil, err
	}
	s.Devices = m.devices
	return s, nil
}

func (c *controller) handle(r request) (*status, error) {
	if c.undo != nil && time.Now().After(c.until) {
		if err := c.rollback(); err != nil {
			return nil, err
		}
	}
	d := c.device
	s, err := d.info()
	if err != nil {
		return nil, err
	}
	switch r.Action {
	case "status":
	case "apply":
		if c.undo != nil || len(r.Changes) == 0 {
			return nil, errors.New("There are no changes, or a previous change is awaiting confirmation.")
		}
		undo := settings{}
		for k, v := range r.Changes {
			if !s.supports(k, v) {
				return nil, fmt.Errorf("Check the value of %s.", k)
			}
			undo[k] = s.Current[k]
		}
		c.notice = ""
		c.undo = undo
		c.proposed = c.saved.clone()
		for key, option := range r.Changes {
			c.proposed[key] = option
		}
		if c.proposed["mac"] == d.Factory {
			delete(c.proposed, "mac")
		}
		if err = d.apply(r.Changes, s); err != nil {
			return nil, errors.Join(err, c.rollback())
		}
		c.until = time.Now().Add(90 * time.Second)
		s, err = d.info()
		if err != nil {
			return nil, errors.Join(err, c.rollback())
		}
	case "confirm":
		if c.undo == nil || time.Now().After(c.until) {
			return nil, errors.New("The confirmation period has expired.")
		}
		for key := range c.undo {
			if s.Current[key] != c.proposed[key] && (key != "mac" || s.Current[key] != d.Factory || c.proposed[key] != "") {
				return nil, fmt.Errorf("The driver did not confirm the value of %s. Revert your changes.", key)
			}
		}
		if err = c.save(c.proposed); err != nil {
			return nil, err
		}
		c.undo = nil
		c.proposed = nil
		c.until = time.Time{}
		c.notice = "Profile saved."
		if !d.Persistent {
			c.notice = "Settings apply until the adapter is disconnected."
		}
	case "rollback":
		if err = c.rollback(); err != nil {
			return nil, err
		}
		s, err = d.info()
		if err != nil {
			return nil, err
		}
	case "forget":
		if c.undo != nil {
			return nil, errors.New("Confirm or revert the pending changes first.")
		}
		if err = c.save(settings{}); err != nil {
			return nil, err
		}
		c.notice = "Profile deleted. Current settings are unchanged."
	default:
		return nil, errors.New("Unknown operation.")
	}
	s.Saved = c.saved
	s.Notice = c.notice
	if c.undo != nil {
		s.Pending = int64(time.Until(c.until).Seconds())
		if s.Pending < 1 {
			s.Pending = 1
		}
	}
	return &s, nil
}

func (c *controller) refresh() {
	if c.undo != nil {
		if time.Now().After(c.until) {
			_ = c.rollback()
		}
		return
	}
	if len(c.saved) == 0 {
		return
	}
	// Reconnecting the adapter or recreating the bridge changes the interface index.
	d := c.device
	key := d.Index + "/" + read(base+d.networkPort()+"/ifindex")
	if c.lastPort == key || !d.present() || d.checkBridge() != nil {
		return
	}
	s, err := d.info()
	if err != nil {
		return
	}
	changes := settings{}
	for k, v := range c.saved {
		if s.Current[k] != v || (k == "mac" && d.Bridge != "" && s.BridgeMAC != v) {
			changes[k] = v
		}
	}
	c.lastPort = key
	if err = d.apply(changes, s); err != nil {
		c.notice = "Some profile settings could not be applied. " + err.Error()
		log.Print(c.notice)
	} else {
		c.notice = ""
	}
}

func (m *manager) serve(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(45 * time.Second))
	var r request
	if err := json.NewDecoder(io.LimitReader(conn, 8192)).Decode(&r); err != nil {
		return
	}
	started := time.Now()
	s, err := m.handle(r)
	elapsed := time.Since(started).Milliseconds()
	response := reply{State: s, HandlerMS: &elapsed}
	if err != nil {
		response.Error = "Error — " + err.Error()
	}
	if err := json.NewEncoder(conn).Encode(response); err != nil {
		log.Printf("Could not send service reply after %d ms: %s", elapsed, traceFailure(err))
	}
}

func daemon() error {
	var m manager
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	defer func() {
		for _, c := range m.controllers {
			_ = c.rollback()
		}
	}()
	_ = os.Remove(socket)
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: socket, Net: "unix"})
	if err != nil {
		return err
	}
	defer func() { _ = l.Close() }()
	if err = os.Chmod(socket, 0660); err != nil {
		return err
	}
	if err := prepareRequestLog(); err != nil {
		log.Print("USB LAN request log unavailable")
	}
	go m.traffic.collect(ctx)
	monitorDone := make(chan struct{})
	go func() {
		defer close(monitorDone)
		m.monitor.collect(ctx)
	}()
	defer func() {
		stop()
		<-monitorDone
	}()
	for ctx.Err() == nil {
		m.sync()
		for _, c := range m.controllers {
			c.refresh()
		}
		_ = l.SetDeadline(time.Now().Add(2 * time.Second))
		conn, err := l.Accept()
		if err == nil {
			m.serve(conn)
		} else if errors.Is(err, os.ErrDeadlineExceeded) {
			continue
		} else {
			return err
		}
	}
	return nil
}

func authenticate() string {
	if os.Getenv("HTTP_COOKIE") == "" {
		return "auth-no-cookie"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	raw, err := exec.CommandContext(ctx, "/usr/syno/synoman/webman/modules/authenticate.cgi").Output()
	if ctx.Err() != nil {
		return "auth-timeout"
	}
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return "auth-exit"
		}
		return "auth-" + traceFailure(err)
	}
	user := strings.TrimSpace(string(raw))
	if user == "" {
		return "auth-empty"
	}
	if strings.ContainsAny(user, "\r\n") {
		return "auth-format"
	}
	groups, err := run("/usr/bin/id", "-G", "--", user)
	if err != nil {
		return "auth-groups"
	}
	for _, gid := range strings.Fields(groups) {
		if gid == "101" {
			return ""
		}
	}
	return "auth-not-admin"
}

func gateway(trace *requestTrace) reply {
	if err := dropCGIPrivileges(); err != nil {
		return reply{Error: "DSM administrator privileges are required."}
	}
	trace.stage = "request"
	if os.Getenv("REQUEST_METHOD") != "POST" || os.Getenv("HTTP_X_USB_LAN") != "1" || os.Getenv("CONTENT_TYPE") != "application/json" {
		return reply{Error: "Sign in to DSM as an administrator and refresh the page."}
	}
	startedAuth := time.Now()
	trace.stage = authenticate()
	trace.auth = time.Since(startedAuth).Milliseconds()
	if trace.stage != "" {
		return reply{Error: "Sign in to DSM as an administrator and refresh the page."}
	}
	trace.stage = "decode"
	var r request
	if err := json.NewDecoder(io.LimitReader(os.Stdin, 8192)).Decode(&r); err != nil {
		return reply{Error: "Check the settings format."}
	}
	switch r.Action {
	case "diagnostics":
		trace.action, trace.stage = "diagnostics", "ok"
		return reply{Recent: recentRequests("")}
	case "status", "stats", "monitor", "apply", "confirm", "rollback", "forget":
		trace.action = r.Action
	default:
		return reply{Error: "Unknown operation."}
	}
	// The package user can read counters without blocking the service command queue.
	if r.Action == "stats" && !r.History {
		trace.stage = "adapter"
		d, err := r.device(ports())
		if err != nil {
			return reply{Error: err.Error()}
		}
		s := d.statistics()
		trace.stage = "ok"
		return reply{State: &s}
	}
	started := time.Now()
	conn, err := net.DialTimeout("unix", socket, 3*time.Second)
	trace.connect = time.Since(started).Milliseconds()
	if err != nil {
		trace.stage = "connect-" + traceFailure(err)
		return reply{Error: "USB LAN is unavailable. Check the r8152 package status."}
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(50 * time.Second))
	var response reply
	started = time.Now()
	if err := json.NewEncoder(conn).Encode(r); err != nil {
		trace.stage = "send-" + traceFailure(err)
		return reply{Error: "The USB LAN service did not respond."}
	}
	decoder := json.NewDecoder(conn)
	err = decoder.Decode(&response)
	trace.service = time.Since(started).Milliseconds()
	if err != nil {
		trace.stage = "receive-" + traceFailure(err)
		return reply{Error: "The USB LAN service did not respond."}
	}
	trace.ipcBytes = decoder.InputOffset()
	if response.HandlerMS != nil {
		trace.handler = *response.HandlerMS
		response.HandlerMS = nil
	}
	trace.stage = "ok"
	if response.Error != "" {
		trace.stage = "service-error"
	}
	return response
}

func dropCGIPrivileges() error {
	if os.Geteuid() != 0 {
		return nil
	}
	account, err := user.Lookup("r8152")
	if err != nil {
		return err
	}
	uid, uidErr := strconv.Atoi(account.Uid)
	gid, gidErr := strconv.Atoi(account.Gid)
	if uidErr != nil || gidErr != nil || uid <= 0 || gid <= 0 {
		return errors.New("invalid r8152 account")
	}
	if err = syscall.Setgroups(nil); err != nil {
		return err
	}
	if err = syscall.Setgid(gid); err != nil {
		return err
	}
	return syscall.Setuid(uid)
}

func main() {
	if os.Getenv("REQUEST_METHOD") != "" {
		writeCGIReply()
		return
	}
	if os.Geteuid() != 0 || len(os.Args) < 2 {
		return
	}
	switch os.Args[1] {
	case "serve":
		if err := daemon(); err != nil {
			log.Fatal(err)
		}
	case "before":
		// Restore the address before the driver script starts DHCP.
		if len(os.Args) != 3 {
			return
		}
		if _, err := os.Stat("/var/packages/r8152/enabled"); err != nil {
			return
		}
		devices := ports()
		identify(devices)
		d, err := (request{Port: os.Args[2]}).device(devices)
		if err != nil || !d.Persistent {
			return
		}
		p, err := loadProfile(d.profilePath())
		if err == nil && p["mac"] != "" {
			if err = d.setMAC(p["mac"], true); err != nil {
				log.Print(err)
			}
		}
	case "migrate":
		if err := migrateProfile(); err != nil {
			log.Fatal(err)
		}
	case "info":
		s, err := new(manager).handle(request{Action: "status"})
		if err != nil {
			log.Fatal(err)
		}
		_ = json.NewEncoder(os.Stdout).Encode(s)
	}
}

func migrateProfile() error {
	var previous status
	if err := json.NewDecoder(os.Stdin).Decode(&previous); err != nil {
		return err
	}
	if previous.Device.Index != "" || previous.Device.Name == "" {
		return nil
	}
	devices := ports()
	identify(devices)
	d, err := (request{Port: previous.Device.Name}).device(devices)
	if err != nil || !d.Persistent || d.Factory != previous.Factory {
		return errors.New("Could not identify the adapter associated with the previous profile.")
	}
	legacy := configDir + "profile.json"
	if _, err = loadProfile(legacy); err != nil {
		return err
	}
	if _, err = os.Stat(d.profilePath()); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err = os.Link(legacy, legacy+".legacy"); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	return os.Rename(legacy, d.profilePath())
}
