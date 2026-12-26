package mmdb

import (
	"net"
	"sync"
	"time"

	mihomoOnce "github.com/metacubex/mihomo/common/once"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	"github.com/oschwald/maxminddb-golang"
)

type databaseType = uint8

const (
	typeMaxmind databaseType = iota
	typeSing
	typeMetaV0
)

var (
	ipReader  IPReader
	asnReader ASNReader
	ipOnce    sync.Once
	ipMu      sync.RWMutex // held by lookups, a closed reader is unmapped memory
	asnMu     sync.RWMutex
	asnRetry  time.Time
)

func LoadFromBytes(buffer []byte) {
	ipOnce.Do(func() {
		mmdb, err := maxminddb.FromBytes(buffer)
		if err != nil {
			log.Fatalln("Can't load mmdb: %s", err.Error())
		}
		ipReader = newIPReader(mmdb)
	})
}

func newIPReader(reader *maxminddb.Reader) IPReader {
	switch reader.Metadata.DatabaseType {
	case "sing-geoip":
		return IPReader{Reader: reader, databaseType: typeSing}
	case "Meta-geoip0":
		return IPReader{Reader: reader, databaseType: typeMetaV0}
	default:
		return IPReader{Reader: reader, databaseType: typeMaxmind}
	}
}

func Verify(path string) bool {
	instance, err := maxminddb.Open(path)
	if err == nil {
		instance.Close()
	}
	return err == nil
}

func IPInstance() IPReader {
	ipOnce.Do(func() {
		mmdbPath := C.Path.MMDB()
		log.Infoln("Load MMDB file: %s", mmdbPath)
		mmdb, err := maxminddb.Open(mmdbPath)
		if err != nil {
			log.Fatalln("Can't load MMDB: %s", err.Error())
		}
		ipReader = newIPReader(mmdb)
	})

	return ipReader
}

// LookupCode excludes ReplaceIP from reader selection through the lookup, an
// update must not unmap the reader in between.
func LookupCode(ip net.IP) []string {
	ipMu.RLock()
	defer ipMu.RUnlock()
	return IPInstance().LookupCode(ip)
}

// ReplaceIP installs a downloaded and validated database. The memory-mapped
// file has to be closed before write can overwrite it. If the file cannot be
// opened afterwards, data itself is served rather than ending the process.
func ReplaceIP(data []byte, write func() error) error {
	ipMu.Lock()
	defer ipMu.Unlock()
	if ipReader.Reader != nil {
		_ = ipReader.Close()
		ipReader = IPReader{}
	}
	ReloadIP()

	writeErr := write()
	reader, err := maxminddb.Open(C.Path.MMDB())
	if err != nil {
		if reader, err = maxminddb.FromBytes(data); err != nil {
			return err
		}
	}
	ipOnce.Do(func() { ipReader = newIPReader(reader) })
	return writeErr
}

// ASN is optional for Smart. A failed download must not terminate the process
// on the next connection, or trigger a filesystem scan on every lookup.
func ASNInstance() ASNReader {
	asnMu.Lock()
	defer asnMu.Unlock()
	return loadASN()
}

// LookupASN holds the same lock from reader selection through the lookup.
// A database update cannot unmap a selected reader in between.
func LookupASN(ip net.IP) (string, string) {
	asnMu.RLock()
	if asnReader.Reader != nil || time.Now().Before(asnRetry) {
		defer asnMu.RUnlock()
		return asnReader.lookupASN(ip)
	}
	asnMu.RUnlock()

	asnMu.Lock()
	defer asnMu.Unlock()
	return loadASN().lookupASN(ip)
}

func loadASN() ASNReader {
	if asnReader.Reader == nil && !time.Now().Before(asnRetry) {
		path := C.Path.ASN()
		reader, err := maxminddb.Open(path)
		if err != nil {
			asnRetry = time.Now().Add(30 * time.Second)
			log.Warnln("Can't load ASN: %s", err)
		} else {
			asnReader = ASNReader{Reader: reader}
		}
	}
	return asnReader
}

func ReloadIP() {
	mihomoOnce.Reset(&ipOnce)
}

// ReplaceASN excludes lookups while the memory-mapped file is closed and
// replaced. The caller must finish downloading and validating it first.
func ReplaceASN(write func() error) error {
	asnMu.Lock()
	defer asnMu.Unlock()
	if asnReader.Reader != nil {
		_ = asnReader.Close()
		asnReader = ASNReader{}
	}
	asnRetry = time.Time{}
	if write != nil {
		return write()
	}
	return nil
}

func ReloadASN() {
	_ = ReplaceASN(nil)
}
