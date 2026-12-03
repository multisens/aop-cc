package catalog

import (
	"cmp"
	"encoding/json"
	"math"
	"slices"

	"github.com/multisens/aop-cc/internal/storage"
)

// Channel is an RF channel detected in the scan, with its LLS tables; BAMT
// is nil when it was not received.
type Channel struct {
	Bsid int
	SLT  SLT
	BAMT *BAMT
}

// SLT holds the members of the SLT (ATSC A/331, 6.3; ABNT NBR 25602, 8.1)
// the catalog reads.
type SLT struct {
	Bandwidth int          `json:"bandwidth"`
	Service   []SLTService `json:"Service"`
}

// SLTService is a Service element of the SLT; mainAvOverTheAir and
// receptionQuality are added to the SLT by the testbed.
type SLTService struct {
	ServiceID        int    `json:"serviceId"`
	GlobalServiceID  string `json:"globalServiceId"`
	ServiceCategory  int    `json:"serviceCategory"`
	MajorChannelNo   *int   `json:"majorChannelNo"`
	MinorChannelNo   *int   `json:"minorChannelNo"`
	Configuration    string `json:"configuration"`
	MainAvOverTheAir bool   `json:"mainAvOverTheAir"`
	ReceptionQuality int    `json:"receptionQuality"`
}

// BAMT holds the members of the BAMT (ABNT NBR 25602, 8.2.2) the catalog
// reads; each BAM is kept as received.
type BAMT struct {
	GroupingType string            `json:"groupingType"`
	BAM          []json.RawMessage `json:"BAM"`
}

// A record of the computation and whether its RF channel was detected in
// this scan.
type candidate struct {
	service     storage.AnnouncedService
	detectedNow bool
}

type wireBAM struct {
	GlobalServiceID string `json:"globalServiceId"`
}

// ABNT NBR 25608, 8.2: ACFR-23, ACFR-24 and ACFR-27; ACFR-35.
const (
	bootstrapCategory = 30
	maxCatalog        = 60
	maxVisible        = 40
	mandatoryGrouping = "mandatoryGrouping"
	optionalGrouping  = "optionalGrouping"
)

// ACFR-23 and ACFR-24: Bootstrap Applications over the air per RF channel,
// by bandwidth in MHz.
var limits = map[int]int{6: 4, 7: 5, 8: 6}

// Compute gives the Application Catalog after a scan (ABNT NBR 25608, 8.2:
// ACFR-06, ACFR-12, ACFR-21 and ACFR-23 to ACFR-28; TV 3.0 Operational
// Guidelines, 8.2), in the order of presentation, with the position of
// each record and the grouping of the items (ACFR-32 to ACFR-35). channels
// are the RF channels detected, in the order of the scan; previous is the
// catalog before it.
func Compute(channels []Channel, previous []storage.AnnouncedService) []storage.AnnouncedService {
	detected := map[int]bool{}
	candidates := []storage.AnnouncedService{}
	for _, channel := range channels {
		detected[channel.Bsid] = true
		candidates = append(candidates, keptOfChannel(channel)...)
	}
	chosen := deduplicate(candidates, previous, detected)
	entries := []candidate{}
	for _, service := range chosen {
		entries = append(entries, candidate{service: service, detectedNow: true})
	}
	for _, service := range previous {
		if !detected[service.Bsid] && !containsService(chosen, service.GlobalServiceID) {
			entries = append(entries, candidate{service: service, detectedNow: false})
		}
	}
	if len(entries) > maxCatalog {
		slices.SortStableFunc(entries, byPriority)
		entries = entries[:maxCatalog]
	}
	catalog := []storage.AnnouncedService{}
	for _, entry := range entries {
		catalog = append(catalog, entry.service)
	}
	slices.SortStableFunc(catalog, byPresentation)
	return placed(catalog)
}

// ACFR-23 to ACFR-26 on one RF channel: its category 30 services with a BAM
// in the BAMT, none if no one is over the air, at most the limit of the
// bandwidth over the air and as many only over the Internet, by virtual
// number.
func keptOfChannel(channel Channel) []storage.AnnouncedService {
	if channel.BAMT == nil {
		return nil
	}
	bams := map[string]json.RawMessage{}
	for _, bam := range channel.BAMT.BAM {
		var wire wireBAM
		if err := json.Unmarshal(bam, &wire); err == nil && wire.GlobalServiceID != "" {
			bams[wire.GlobalServiceID] = bam
		}
	}
	overTheAir := []storage.AnnouncedService{}
	internetOnly := []storage.AnnouncedService{}
	for _, service := range channel.SLT.Service {
		bam, announced := bams[service.GlobalServiceID]
		if service.ServiceCategory != bootstrapCategory || !announced {
			continue
		}
		record := recordOf(channel, service, bam)
		if record.MainAvOverTheAir {
			overTheAir = append(overTheAir, record)
		} else {
			internetOnly = append(internetOnly, record)
		}
	}
	if len(overTheAir) == 0 {
		return nil
	}
	limit := limits[channel.SLT.Bandwidth]
	slices.SortStableFunc(overTheAir, byVirtualNumber)
	slices.SortStableFunc(internetOnly, byVirtualNumber)
	return slices.Concat(overTheAir[:min(limit, len(overTheAir))], internetOnly[:min(limit, len(internetOnly))])
}

// ACFR-12: one record per globalServiceId. A service already in the catalog
// keeps the instance of its RF channel; if that channel was not detected,
// the previous record is retained and the new instances are disregarded.
// Otherwise the first instance in the order of the scan. The result keeps
// the order of the first instance of each service.
func deduplicate(candidates []storage.AnnouncedService, previous []storage.AnnouncedService,
	detected map[int]bool) []storage.AnnouncedService {
	instances := map[string][]storage.AnnouncedService{}
	order := []string{}
	for _, record := range candidates {
		if _, seen := instances[record.GlobalServiceID]; !seen {
			order = append(order, record.GlobalServiceID)
		}
		instances[record.GlobalServiceID] = append(instances[record.GlobalServiceID], record)
	}
	chosen := []storage.AnnouncedService{}
	for _, globalServiceID := range order {
		found := instances[globalServiceID]
		before, wasListed := findService(previous, globalServiceID)
		if !wasListed {
			chosen = append(chosen, found[0])
			continue
		}
		sameChannel := slices.IndexFunc(found, func(record storage.AnnouncedService) bool {
			return record.Bsid == before.Bsid
		})
		if sameChannel >= 0 {
			chosen = append(chosen, found[sameChannel])
		} else if detected[before.Bsid] {
			chosen = append(chosen, found[0])
		}
	}
	return chosen
}

// The position of each record, from 1 in the order of presentation, and,
// in each grouping shown as one item, the representative of the others:
// its member of lowest virtual number. A mandatory grouping is always one
// item; the optional ones only when the expanded catalog does not fit in
// maxVisible items.
func placed(catalog []storage.AnnouncedService) []storage.AnnouncedService {
	singles := 0
	optionalMembers := 0
	mandatoryGroups := map[int]bool{}
	for _, service := range catalog {
		switch service.GroupingType {
		case mandatoryGrouping:
			mandatoryGroups[service.Bsid] = true
		case optionalGrouping:
			optionalMembers++
		default:
			singles++
		}
	}
	expandOptional := singles+len(mandatoryGroups)+optionalMembers <= maxVisible
	representatives := map[int]string{}
	for i := range catalog {
		service := &catalog[i]
		service.Position = i + 1
		service.GroupedUnder = ""
		grouped := service.GroupingType == mandatoryGrouping ||
			(service.GroupingType == optionalGrouping && !expandOptional)
		if !grouped {
			continue
		}
		representative, hasOne := representatives[service.Bsid]
		if hasOne {
			service.GroupedUnder = representative
		} else {
			representatives[service.Bsid] = service.GlobalServiceID
		}
	}
	return catalog
}

func recordOf(channel Channel, service SLTService, bam json.RawMessage) storage.AnnouncedService {
	return storage.AnnouncedService{
		GlobalServiceID:  service.GlobalServiceID,
		Bsid:             channel.Bsid,
		ServiceID:        service.ServiceID,
		MajorChannelNo:   service.MajorChannelNo,
		MinorChannelNo:   service.MinorChannelNo,
		MainAvOverTheAir: service.MainAvOverTheAir,
		ReceptionQuality: service.ReceptionQuality,
		GroupingType:     channel.BAMT.GroupingType,
		Configuration:    service.Configuration,
		BAM:              bam,
	}
}

// ACFR-28: detected now before not detected, over the air before only over
// the Internet; among those detected, receptionQuality decreasing; then the
// virtual number.
func byPriority(one candidate, other candidate) int {
	byRank := cmp.Compare(rank(one), rank(other))
	if byRank != 0 {
		return byRank
	}
	if one.detectedNow {
		byQuality := cmp.Compare(other.service.ReceptionQuality, one.service.ReceptionQuality)
		if byQuality != 0 {
			return byQuality
		}
	}
	return byPresentation(one.service, other.service)
}

func rank(entry candidate) int {
	value := 0
	if !entry.detectedNow {
		value += 2
	}
	if !entry.service.MainAvOverTheAir {
		value++
	}
	return value
}

// ACFR-06: the virtual number increasing, then the globalServiceId.
func byPresentation(one storage.AnnouncedService, other storage.AnnouncedService) int {
	byNumber := byVirtualNumber(one, other)
	if byNumber != 0 {
		return byNumber
	}
	return cmp.Compare(one.GlobalServiceID, other.GlobalServiceID)
}

// (majorChannelNo, minorChannelNo) increasing; without them, at the end.
func byVirtualNumber(one storage.AnnouncedService, other storage.AnnouncedService) int {
	byMajor := cmp.Compare(numberOrLast(one.MajorChannelNo), numberOrLast(other.MajorChannelNo))
	if byMajor != 0 {
		return byMajor
	}
	return cmp.Compare(numberOrLast(one.MinorChannelNo), numberOrLast(other.MinorChannelNo))
}

func numberOrLast(value *int) int {
	if value == nil {
		return math.MaxInt
	}
	return *value
}

func findService(services []storage.AnnouncedService, globalServiceID string) (storage.AnnouncedService, bool) {
	index := slices.IndexFunc(services, func(service storage.AnnouncedService) bool {
		return service.GlobalServiceID == globalServiceID
	})
	if index < 0 {
		return storage.AnnouncedService{}, false
	}
	return services[index], true
}

func containsService(services []storage.AnnouncedService, globalServiceID string) bool {
	_, found := findService(services, globalServiceID)
	return found
}
