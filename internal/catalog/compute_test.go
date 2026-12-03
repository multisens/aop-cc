package catalog

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	"github.com/multisens/aop-cc/internal/storage"
)

type serviceOptions struct {
	major         int
	minor         int
	overTheAir    bool
	quality       int
	category      int
	globalService string
}

type channelOptions struct {
	bandwidth    int
	groupingType string
}

const icon = `<svg xmlns="http://www.w3.org/2000/svg"/>`

func gsidOf(n int) string {
	return fmt.Sprintf("urn:tv30:service:%d", n)
}

// An SLT entry: n is the serviceId and, by default, the minor of the
// virtual number.
func svc(n int, change func(*serviceOptions)) SLTService {
	options := serviceOptions{major: 10, minor: n, overTheAir: true, quality: 80, category: bootstrapCategory,
		globalService: gsidOf(n)}
	if change != nil {
		change(&options)
	}
	major := options.major
	minor := options.minor
	return SLTService{
		ServiceID:        n,
		GlobalServiceID:  options.globalService,
		ServiceCategory:  options.category,
		MajorChannelNo:   &major,
		MinorChannelNo:   &minor,
		Configuration:    "Broadcast",
		MainAvOverTheAir: options.overTheAir,
		ReceptionQuality: options.quality,
	}
}

// A detected RF channel with a BAM for each service.
func channel(bsid int, services []SLTService, change func(*channelOptions)) Channel {
	options := channelOptions{bandwidth: 6}
	if change != nil {
		change(&options)
	}
	bamt := BAMT{GroupingType: options.groupingType, BAM: []json.RawMessage{}}
	for _, service := range services {
		bam, _ := json.Marshal(map[string]any{"globalServiceId": service.GlobalServiceID, "appVersion": 1,
			"appName": fmt.Sprintf("S%d", service.ServiceID), "backgroundColor": "#000000",
			"foregroundColor": "#ffffff", "appIcon": icon, "bannerIcon": icon})
		bamt.BAM = append(bamt.BAM, bam)
	}
	return Channel{Bsid: bsid, SLT: SLT{Bandwidth: options.bandwidth, Service: services}, BAMT: &bamt}
}

func services(from int, count int, change func(*serviceOptions)) []SLTService {
	list := []SLTService{}
	for n := from; n < from+count; n++ {
		list = append(list, svc(n, change))
	}
	return list
}

func ids(catalog []storage.AnnouncedService) []string {
	list := []string{}
	for _, service := range catalog {
		list = append(list, service.GlobalServiceID)
	}
	return list
}

func gsids(numbers ...int) []string {
	list := []string{}
	for _, n := range numbers {
		list = append(list, gsidOf(n))
	}
	return list
}

func internetOnly(options *serviceOptions) {
	options.overTheAir = false
}

func onMajor(major int) func(*serviceOptions) {
	return func(options *serviceOptions) {
		options.major = major
	}
}

func grouping(groupingType string) func(*channelOptions) {
	return func(options *channelOptions) {
		options.groupingType = groupingType
	}
}

// Fifteen RF channels of four services each, the services of channel b
// numbered from b*10 and on major b.
func fifteenChannels() []Channel {
	channels := []Channel{}
	for b := 1; b <= 15; b++ {
		channels = append(channels, channel(b, services(b*10, 4, onMajor(b)), nil))
	}
	return channels
}

func TestSixMHzKeepsFourOverTheAir(t *testing.T) {
	catalog := Compute([]Channel{channel(10, services(1, 5, nil), nil)}, nil)
	if got := ids(catalog); !reflect.DeepEqual(got, gsids(1, 2, 3, 4)) {
		t.Fatalf("catalog %v", got)
	}
}

func TestFourOverTheAirAndFourInternetOnly(t *testing.T) {
	list := append(services(1, 4, nil), services(5, 4, internetOnly)...)
	if got := len(Compute([]Channel{channel(10, list, nil)}, nil)); got != 8 {
		t.Fatalf("%d in the catalog", got)
	}
}

// ACFR-26.
func TestChannelOnlyInternetOnlyKeepsNone(t *testing.T) {
	channels := []Channel{channel(10, services(1, 3, internetOnly), nil), channel(11, []SLTService{svc(9, nil)}, nil)}
	if got := ids(Compute(channels, nil)); !reflect.DeepEqual(got, gsids(9)) {
		t.Fatalf("catalog %v", got)
	}
}

// ACFR-12.
func TestSameServiceOnTwoChannelsKeepsTheListedOne(t *testing.T) {
	sameService := func(options *serviceOptions) {
		options.globalService = gsidOf(1)
		options.major = 20
	}
	onChannel20 := channel(20, []SLTService{svc(2, sameService)}, nil)
	channels := []Channel{channel(10, []SLTService{svc(1, nil)}, nil), onChannel20}
	before := Compute([]Channel{onChannel20}, nil)
	catalog := Compute(channels, before)
	if len(catalog) != 1 || catalog[0].Bsid != 20 {
		t.Fatalf("catalog %+v", catalog)
	}
	if first := Compute(channels, nil); first[0].Bsid != 10 {
		t.Fatalf("without a previous catalog, bsid %d", first[0].Bsid)
	}
}

// ACFR-27 and ACFR-28.
func TestSixtyOneDetectedKeepsSixty(t *testing.T) {
	channels := fifteenChannels()
	weak := func(options *serviceOptions) {
		options.major = 16
		options.quality = 10
	}
	channels = append(channels, channel(16, []SLTService{svc(500, weak)}, nil))
	catalog := Compute(channels, nil)
	if len(catalog) != maxCatalog {
		t.Fatalf("%d in the catalog", len(catalog))
	}
	if _, found := findService(catalog, gsidOf(500)); found {
		t.Fatal("the lowest receptionQuality stayed")
	}
}

// ACFR-21.
func TestChannelNotDetectedKeepsItsServices(t *testing.T) {
	before := Compute([]Channel{channel(10, []SLTService{svc(1, nil)}, nil),
		channel(20, []SLTService{svc(2, onMajor(20))}, nil)}, nil)
	catalog := Compute([]Channel{channel(10, []SLTService{svc(1, nil)}, nil)}, before)
	if got := ids(catalog); !reflect.DeepEqual(got, gsids(1, 2)) {
		t.Fatalf("catalog %v", got)
	}
}

// TV 3.0 Operational Guidelines, 8.2.
func TestServiceWithdrawnFromDetectedChannelLeaves(t *testing.T) {
	before := Compute([]Channel{channel(10, services(1, 2, nil), nil)}, nil)
	now := channel(10, []SLTService{svc(1, nil)}, nil)
	now.BAMT.BAM[0] = json.RawMessage(`{"globalServiceId":"urn:tv30:service:1","appName":"Novo"}`)
	catalog := Compute([]Channel{now}, before)
	if got := ids(catalog); !reflect.DeepEqual(got, gsids(1)) {
		t.Fatalf("catalog %v", got)
	}
	if !json.Valid(catalog[0].BAM) || string(catalog[0].BAM) != string(now.BAMT.BAM[0]) {
		t.Fatalf("BAM %s", catalog[0].BAM)
	}
}

func TestWithoutBAMOtherCategoryOrBAMTLeaves(t *testing.T) {
	otherCategory := func(options *serviceOptions) {
		options.category = 31
	}
	withBam := channel(10, []SLTService{svc(1, nil), svc(2, nil), svc(3, otherCategory)}, nil)
	withBam.BAMT.BAM = withBam.BAMT.BAM[:1]
	withBam.BAMT.BAM = append(withBam.BAMT.BAM, json.RawMessage(`{"globalServiceId":"urn:tv30:service:3"}`))
	withoutBamt := channel(11, []SLTService{svc(4, nil)}, nil)
	withoutBamt.BAMT = nil
	if got := ids(Compute([]Channel{withBam, withoutBamt}, nil)); !reflect.DeepEqual(got, gsids(1)) {
		t.Fatalf("catalog %v", got)
	}
}

// ACFR-23 and ACFR-24.
func TestLimitsByBandwidth(t *testing.T) {
	for bandwidth, limit := range map[int]int{7: 5, 8: 6} {
		width := func(options *channelOptions) {
			options.bandwidth = bandwidth
		}
		if got := len(Compute([]Channel{channel(10, services(1, 9, nil), width)}, nil)); got != limit {
			t.Fatalf("%d MHz: %d in the catalog", bandwidth, got)
		}
	}
}

// ACFR-28, 3 and 4.
func TestAboveSixtyRetainedComeLast(t *testing.T) {
	internetOn90 := func(options *serviceOptions) {
		options.major = 90
		options.overTheAir = false
	}
	before := Compute([]Channel{channel(90, []SLTService{svc(901, onMajor(90)), svc(902, internetOn90)}, nil)}, nil)
	catalog := Compute(fifteenChannels(), before)
	if len(catalog) != maxCatalog {
		t.Fatalf("%d in the catalog", len(catalog))
	}
	if containsService(catalog, gsidOf(901)) || containsService(catalog, gsidOf(902)) {
		t.Fatal("a retained one stayed")
	}
	channels := fifteenChannels()[:14]
	channels = append(channels, channel(15, services(150, 3, onMajor(15)), nil))
	catalog = Compute(channels, before)
	if len(catalog) != maxCatalog {
		t.Fatalf("%d in the catalog", len(catalog))
	}
	if !containsService(catalog, gsidOf(901)) || containsService(catalog, gsidOf(902)) {
		t.Fatal("the retained over the air leaves or the Internet only one stays")
	}
}

// ACFR-06.
func TestOrderOfPresentation(t *testing.T) {
	numbered := func(major int, minor int) func(*serviceOptions) {
		return func(options *serviceOptions) {
			options.major = major
			options.minor = minor
		}
	}
	catalog := Compute([]Channel{channel(20, []SLTService{svc(3, numbered(2, 1))}, nil),
		channel(10, []SLTService{svc(1, numbered(1, 5)), svc(2, numbered(1, 2))}, nil)}, nil)
	if got := ids(catalog); !reflect.DeepEqual(got, gsids(2, 1, 3)) {
		t.Fatalf("catalog %v", got)
	}
	for i, service := range catalog {
		if service.Position != i+1 {
			t.Fatalf("position of %s: %d", service.GlobalServiceID, service.Position)
		}
	}
}

// ACFR-32 and ACFR-34.
func TestMandatoryGroupingIsOneItem(t *testing.T) {
	catalog := Compute([]Channel{channel(10, []SLTService{svc(1, nil)}, nil),
		channel(20, []SLTService{svc(3, onMajor(20)), svc(2, onMajor(20))}, grouping(mandatoryGrouping))}, nil)
	if got := ids(catalog); !reflect.DeepEqual(got, gsids(1, 2, 3)) {
		t.Fatalf("catalog %v", got)
	}
	under := []string{catalog[0].GroupedUnder, catalog[1].GroupedUnder, catalog[2].GroupedUnder}
	if !reflect.DeepEqual(under, []string{"", "", gsidOf(2)}) {
		t.Fatalf("groupedUnder %v", under)
	}
}

// ACFR-33 and ACFR-35.
func TestOptionalGroupingExpandedOnlyIfAllFit(t *testing.T) {
	optional := channel(5, []SLTService{svc(1, onMajor(5)), svc(2, onMajor(5))}, grouping(optionalGrouping))
	catalog := Compute([]Channel{optional, channel(10, []SLTService{svc(3, nil)}, nil)}, nil)
	for _, service := range catalog {
		if service.GroupedUnder != "" {
			t.Fatalf("%s grouped", service.GlobalServiceID)
		}
	}
	channels := []Channel{optional}
	for b := 11; b <= 20; b++ {
		channels = append(channels, channel(b, services(b*10, 4, onMajor(b)), nil))
	}
	catalog = Compute(channels, nil)
	grouped := 0
	for _, service := range catalog {
		if service.GroupedUnder != "" {
			grouped++
		}
	}
	if len(catalog)-grouped != 41 || catalog[1].GroupedUnder != gsidOf(1) {
		t.Fatalf("%d items, groupedUnder of the second %q", len(catalog)-grouped, catalog[1].GroupedUnder)
	}
}
