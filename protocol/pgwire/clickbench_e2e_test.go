package pgwire

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	treedb "treedb.dev"
	"treedb.dev/collections"
	tdbsql "treedb.dev/sql"
)

const clickbenchE2ECreateTableSQL = `CREATE TABLE hits (
    WatchID BIGINT NOT NULL,
    JavaEnable SMALLINT NOT NULL,
    Title TEXT NOT NULL,
    GoodEvent SMALLINT NOT NULL,
    EventTime TIMESTAMP NOT NULL,
    EventDate Date NOT NULL,
    CounterID INTEGER NOT NULL,
    ClientIP INTEGER NOT NULL,
    RegionID INTEGER NOT NULL,
    UserID BIGINT NOT NULL,
    CounterClass SMALLINT NOT NULL,
    OS SMALLINT NOT NULL,
    UserAgent SMALLINT NOT NULL,
    URL TEXT NOT NULL,
    Referer TEXT NOT NULL,
    IsRefresh SMALLINT NOT NULL,
    RefererCategoryID SMALLINT NOT NULL,
    RefererRegionID INTEGER NOT NULL,
    URLCategoryID SMALLINT NOT NULL,
    URLRegionID INTEGER NOT NULL,
    ResolutionWidth SMALLINT NOT NULL,
    ResolutionHeight SMALLINT NOT NULL,
    ResolutionDepth SMALLINT NOT NULL,
    FlashMajor SMALLINT NOT NULL,
    FlashMinor SMALLINT NOT NULL,
    FlashMinor2 TEXT NOT NULL,
    NetMajor SMALLINT NOT NULL,
    NetMinor SMALLINT NOT NULL,
    UserAgentMajor SMALLINT NOT NULL,
    UserAgentMinor VARCHAR(255) NOT NULL,
    CookieEnable SMALLINT NOT NULL,
    JavascriptEnable SMALLINT NOT NULL,
    IsMobile SMALLINT NOT NULL,
    MobilePhone SMALLINT NOT NULL,
    MobilePhoneModel TEXT NOT NULL,
    Params TEXT NOT NULL,
    IPNetworkID INTEGER NOT NULL,
    TraficSourceID SMALLINT NOT NULL,
    SearchEngineID SMALLINT NOT NULL,
    SearchPhrase TEXT NOT NULL,
    AdvEngineID SMALLINT NOT NULL,
    IsArtifical SMALLINT NOT NULL,
    WindowClientWidth SMALLINT NOT NULL,
    WindowClientHeight SMALLINT NOT NULL,
    ClientTimeZone SMALLINT NOT NULL,
    ClientEventTime TIMESTAMP NOT NULL,
    SilverlightVersion1 SMALLINT NOT NULL,
    SilverlightVersion2 SMALLINT NOT NULL,
    SilverlightVersion3 INTEGER NOT NULL,
    SilverlightVersion4 SMALLINT NOT NULL,
    PageCharset TEXT NOT NULL,
    CodeVersion INTEGER NOT NULL,
    IsLink SMALLINT NOT NULL,
    IsDownload SMALLINT NOT NULL,
    IsNotBounce SMALLINT NOT NULL,
    FUniqID BIGINT NOT NULL,
    OriginalURL TEXT NOT NULL,
    HID INTEGER NOT NULL,
    IsOldCounter SMALLINT NOT NULL,
    IsEvent SMALLINT NOT NULL,
    IsParameter SMALLINT NOT NULL,
    DontCountHits SMALLINT NOT NULL,
    WithHash SMALLINT NOT NULL,
    HitColor CHAR NOT NULL,
    LocalEventTime TIMESTAMP NOT NULL,
    Age SMALLINT NOT NULL,
    Sex SMALLINT NOT NULL,
    Income SMALLINT NOT NULL,
    Interests SMALLINT NOT NULL,
    Robotness SMALLINT NOT NULL,
    RemoteIP INTEGER NOT NULL,
    WindowName INTEGER NOT NULL,
    OpenerName INTEGER NOT NULL,
    HistoryLength SMALLINT NOT NULL,
    BrowserLanguage TEXT NOT NULL,
    BrowserCountry TEXT NOT NULL,
    SocialNetwork TEXT NOT NULL,
    SocialAction TEXT NOT NULL,
    HTTPError SMALLINT NOT NULL,
    SendTiming INTEGER NOT NULL,
    DNSTiming INTEGER NOT NULL,
    ConnectTiming INTEGER NOT NULL,
    ResponseStartTiming INTEGER NOT NULL,
    ResponseEndTiming INTEGER NOT NULL,
    FetchTiming INTEGER NOT NULL,
    SocialSourceNetworkID SMALLINT NOT NULL,
    SocialSourcePage TEXT NOT NULL,
    ParamPrice BIGINT NOT NULL,
    ParamOrderID TEXT NOT NULL,
    ParamCurrency TEXT NOT NULL,
    ParamCurrencyID SMALLINT NOT NULL,
    OpenstatServiceName TEXT NOT NULL,
    OpenstatCampaignID TEXT NOT NULL,
    OpenstatAdID TEXT NOT NULL,
    OpenstatSourceID TEXT NOT NULL,
    UTMSource TEXT NOT NULL,
    UTMMedium TEXT NOT NULL,
    UTMCampaign TEXT NOT NULL,
    UTMContent TEXT NOT NULL,
    UTMTerm TEXT NOT NULL,
    FromTag TEXT NOT NULL,
    HasGCLID SMALLINT NOT NULL,
    RefererHash BIGINT NOT NULL,
    URLHash BIGINT NOT NULL,
    CLID INTEGER NOT NULL
) ORDER BY (CounterID, EventDate, UserID)`

// clickbenchE2EQueries holds all 43 official ClickBench SQL queries (Q0-Q42)
// verbatim from ClickHouse/ClickBench/postgresql/queries.sql.
var clickbenchE2EQueries = []string{
	"SELECT COUNT(*) FROM hits",
	"SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0",
	"SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM hits",
	"SELECT AVG(UserID) FROM hits",
	"SELECT COUNT(DISTINCT UserID) FROM hits",
	"SELECT COUNT(DISTINCT SearchPhrase) FROM hits",
	"SELECT MIN(EventDate), MAX(EventDate) FROM hits",
	"SELECT AdvEngineID, COUNT(*) FROM hits WHERE AdvEngineID <> 0 GROUP BY AdvEngineID ORDER BY COUNT(*) DESC",
	"SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM hits GROUP BY RegionID ORDER BY u DESC LIMIT 10",
	"SELECT RegionID, SUM(AdvEngineID), COUNT(*) AS c, AVG(ResolutionWidth), COUNT(DISTINCT UserID) FROM hits GROUP BY RegionID ORDER BY c DESC LIMIT 10",
	"SELECT MobilePhoneModel, COUNT(DISTINCT UserID) AS u FROM hits WHERE MobilePhoneModel <> '' GROUP BY MobilePhoneModel ORDER BY u DESC LIMIT 10",
	"SELECT MobilePhone, MobilePhoneModel, COUNT(DISTINCT UserID) AS u FROM hits WHERE MobilePhoneModel <> '' GROUP BY MobilePhone, MobilePhoneModel ORDER BY u DESC LIMIT 10",
	"SELECT SearchPhrase, COUNT(*) AS c FROM hits WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
	"SELECT SearchPhrase, COUNT(DISTINCT UserID) AS u FROM hits WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY u DESC LIMIT 10",
	"SELECT SearchEngineID, SearchPhrase, COUNT(*) AS c FROM hits WHERE SearchPhrase <> '' GROUP BY SearchEngineID, SearchPhrase ORDER BY c DESC LIMIT 10",
	"SELECT UserID, COUNT(*) FROM hits GROUP BY UserID ORDER BY COUNT(*) DESC LIMIT 10",
	"SELECT UserID, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, SearchPhrase ORDER BY COUNT(*) DESC LIMIT 10",
	"SELECT UserID, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, SearchPhrase LIMIT 10",
	"SELECT UserID, extract(minute FROM EventTime) AS m, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, m, SearchPhrase ORDER BY COUNT(*) DESC LIMIT 10",
	"SELECT UserID FROM hits WHERE UserID = 435090932899640449",
	"SELECT COUNT(*) FROM hits WHERE URL LIKE '%google%'",
	"SELECT SearchPhrase, MIN(URL), COUNT(*) AS c FROM hits WHERE URL LIKE '%google%' AND SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
	"SELECT SearchPhrase, MIN(URL), MIN(Title), COUNT(*) AS c, COUNT(DISTINCT UserID) FROM hits WHERE Title LIKE '%Google%' AND URL NOT LIKE '%.google.%' AND SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
	"SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10",
	"SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' ORDER BY EventTime LIMIT 10",
	"SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' ORDER BY SearchPhrase LIMIT 10",
	"SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' ORDER BY EventTime, SearchPhrase LIMIT 10",
	"SELECT CounterID, AVG(length(URL)) AS l, COUNT(*) AS c FROM hits WHERE URL <> '' GROUP BY CounterID HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25",
	"SELECT REGEXP_REPLACE(Referer, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS k, AVG(length(Referer)) AS l, COUNT(*) AS c, MIN(Referer) FROM hits WHERE Referer <> '' GROUP BY k HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25",
	"SELECT SUM(ResolutionWidth), SUM(ResolutionWidth + 1), SUM(ResolutionWidth + 2), SUM(ResolutionWidth + 3), SUM(ResolutionWidth + 4), SUM(ResolutionWidth + 5), SUM(ResolutionWidth + 6), SUM(ResolutionWidth + 7), SUM(ResolutionWidth + 8), SUM(ResolutionWidth + 9), SUM(ResolutionWidth + 10), SUM(ResolutionWidth + 11), SUM(ResolutionWidth + 12), SUM(ResolutionWidth + 13), SUM(ResolutionWidth + 14), SUM(ResolutionWidth + 15), SUM(ResolutionWidth + 16), SUM(ResolutionWidth + 17), SUM(ResolutionWidth + 18), SUM(ResolutionWidth + 19), SUM(ResolutionWidth + 20), SUM(ResolutionWidth + 21), SUM(ResolutionWidth + 22), SUM(ResolutionWidth + 23), SUM(ResolutionWidth + 24), SUM(ResolutionWidth + 25), SUM(ResolutionWidth + 26), SUM(ResolutionWidth + 27), SUM(ResolutionWidth + 28), SUM(ResolutionWidth + 29), SUM(ResolutionWidth + 30), SUM(ResolutionWidth + 31), SUM(ResolutionWidth + 32), SUM(ResolutionWidth + 33), SUM(ResolutionWidth + 34), SUM(ResolutionWidth + 35), SUM(ResolutionWidth + 36), SUM(ResolutionWidth + 37), SUM(ResolutionWidth + 38), SUM(ResolutionWidth + 39), SUM(ResolutionWidth + 40), SUM(ResolutionWidth + 41), SUM(ResolutionWidth + 42), SUM(ResolutionWidth + 43), SUM(ResolutionWidth + 44), SUM(ResolutionWidth + 45), SUM(ResolutionWidth + 46), SUM(ResolutionWidth + 47), SUM(ResolutionWidth + 48), SUM(ResolutionWidth + 49), SUM(ResolutionWidth + 50), SUM(ResolutionWidth + 51), SUM(ResolutionWidth + 52), SUM(ResolutionWidth + 53), SUM(ResolutionWidth + 54), SUM(ResolutionWidth + 55), SUM(ResolutionWidth + 56), SUM(ResolutionWidth + 57), SUM(ResolutionWidth + 58), SUM(ResolutionWidth + 59), SUM(ResolutionWidth + 60), SUM(ResolutionWidth + 61), SUM(ResolutionWidth + 62), SUM(ResolutionWidth + 63), SUM(ResolutionWidth + 64), SUM(ResolutionWidth + 65), SUM(ResolutionWidth + 66), SUM(ResolutionWidth + 67), SUM(ResolutionWidth + 68), SUM(ResolutionWidth + 69), SUM(ResolutionWidth + 70), SUM(ResolutionWidth + 71), SUM(ResolutionWidth + 72), SUM(ResolutionWidth + 73), SUM(ResolutionWidth + 74), SUM(ResolutionWidth + 75), SUM(ResolutionWidth + 76), SUM(ResolutionWidth + 77), SUM(ResolutionWidth + 78), SUM(ResolutionWidth + 79), SUM(ResolutionWidth + 80), SUM(ResolutionWidth + 81), SUM(ResolutionWidth + 82), SUM(ResolutionWidth + 83), SUM(ResolutionWidth + 84), SUM(ResolutionWidth + 85), SUM(ResolutionWidth + 86), SUM(ResolutionWidth + 87), SUM(ResolutionWidth + 88), SUM(ResolutionWidth + 89) FROM hits",
	"SELECT SearchEngineID, ClientIP, COUNT(*) AS c, SUM(IsRefresh), AVG(ResolutionWidth) FROM hits WHERE SearchPhrase <> '' GROUP BY SearchEngineID, ClientIP ORDER BY c DESC LIMIT 10",
	"SELECT WatchID, ClientIP, COUNT(*) AS c, SUM(IsRefresh), AVG(ResolutionWidth) FROM hits WHERE SearchPhrase <> '' GROUP BY WatchID, ClientIP ORDER BY c DESC LIMIT 10",
	"SELECT WatchID, ClientIP, COUNT(*) AS c, SUM(IsRefresh), AVG(ResolutionWidth) FROM hits GROUP BY WatchID, ClientIP ORDER BY c DESC LIMIT 10",
	"SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL ORDER BY c DESC LIMIT 10",
	"SELECT 1, URL, COUNT(*) AS c FROM hits GROUP BY 1, URL ORDER BY c DESC LIMIT 10",
	"SELECT ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3, COUNT(*) AS c FROM hits GROUP BY ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3 ORDER BY c DESC LIMIT 10",
	"SELECT URL, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' AND DontCountHits = 0 AND IsRefresh = 0 AND URL <> '' GROUP BY URL ORDER BY PageViews DESC LIMIT 10",
	"SELECT Title, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' AND DontCountHits = 0 AND IsRefresh = 0 AND Title <> '' GROUP BY Title ORDER BY PageViews DESC LIMIT 10",
	"SELECT URL, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' AND IsRefresh = 0 AND IsLink <> 0 AND IsDownload = 0 GROUP BY URL ORDER BY PageViews DESC LIMIT 10 OFFSET 1000",
	"SELECT TraficSourceID, SearchEngineID, AdvEngineID, CASE WHEN (SearchEngineID = 0 AND AdvEngineID = 0) THEN Referer ELSE '' END AS Src, URL AS Dst, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' AND IsRefresh = 0 GROUP BY TraficSourceID, SearchEngineID, AdvEngineID, Src, Dst ORDER BY PageViews DESC LIMIT 10 OFFSET 1000",
	"SELECT URLHash, EventDate, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' AND IsRefresh = 0 AND TraficSourceID IN (-1, 6) AND RefererHash = 3594120000172545465 GROUP BY URLHash, EventDate ORDER BY PageViews DESC LIMIT 10 OFFSET 100",
	"SELECT WindowClientWidth, WindowClientHeight, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' AND IsRefresh = 0 AND DontCountHits = 0 AND URLHash = 2868770270353813622 GROUP BY WindowClientWidth, WindowClientHeight ORDER BY PageViews DESC LIMIT 10 OFFSET 10000",
	"SELECT DATE_TRUNC('minute', EventTime) AS M, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-14' AND EventDate <= '2013-07-15' AND IsRefresh = 0 AND DontCountHits = 0 GROUP BY DATE_TRUNC('minute', EventTime) ORDER BY DATE_TRUNC('minute', EventTime) LIMIT 10 OFFSET 1000",
}

// clickbenchParquetRow models all 105 ClickBench hits columns matching the
// upstream hits.parquet physical layout (raw int32 EventDate epoch days and
// raw int64 EventTime/ClientEventTime/LocalEventTime epoch seconds).
type clickbenchParquetRow struct {
	WatchID               int64  `parquet:"WatchID"`
	JavaEnable            int16  `parquet:"JavaEnable"`
	Title                 string `parquet:"Title"`
	GoodEvent             int16  `parquet:"GoodEvent"`
	EventTime             int64  `parquet:"EventTime"`
	EventDate             int32  `parquet:"EventDate"`
	CounterID             int32  `parquet:"CounterID"`
	ClientIP              int32  `parquet:"ClientIP"`
	RegionID              int32  `parquet:"RegionID"`
	UserID                int64  `parquet:"UserID"`
	CounterClass          int16  `parquet:"CounterClass"`
	OS                    int16  `parquet:"OS"`
	UserAgent             int16  `parquet:"UserAgent"`
	URL                   string `parquet:"URL"`
	Referer               string `parquet:"Referer"`
	IsRefresh             int16  `parquet:"IsRefresh"`
	RefererCategoryID     int16  `parquet:"RefererCategoryID"`
	RefererRegionID       int32  `parquet:"RefererRegionID"`
	URLCategoryID         int16  `parquet:"URLCategoryID"`
	URLRegionID           int32  `parquet:"URLRegionID"`
	ResolutionWidth       int16  `parquet:"ResolutionWidth"`
	ResolutionHeight      int16  `parquet:"ResolutionHeight"`
	ResolutionDepth       int16  `parquet:"ResolutionDepth"`
	FlashMajor            int16  `parquet:"FlashMajor"`
	FlashMinor            int16  `parquet:"FlashMinor"`
	FlashMinor2           string `parquet:"FlashMinor2"`
	NetMajor              int16  `parquet:"NetMajor"`
	NetMinor              int16  `parquet:"NetMinor"`
	UserAgentMajor        int16  `parquet:"UserAgentMajor"`
	UserAgentMinor        string `parquet:"UserAgentMinor"`
	CookieEnable          int16  `parquet:"CookieEnable"`
	JavascriptEnable      int16  `parquet:"JavascriptEnable"`
	IsMobile              int16  `parquet:"IsMobile"`
	MobilePhone           int16  `parquet:"MobilePhone"`
	MobilePhoneModel      string `parquet:"MobilePhoneModel"`
	Params                string `parquet:"Params"`
	IPNetworkID           int32  `parquet:"IPNetworkID"`
	TraficSourceID        int16  `parquet:"TraficSourceID"`
	SearchEngineID        int16  `parquet:"SearchEngineID"`
	SearchPhrase          string `parquet:"SearchPhrase"`
	AdvEngineID           int16  `parquet:"AdvEngineID"`
	IsArtifical           int16  `parquet:"IsArtifical"`
	WindowClientWidth     int16  `parquet:"WindowClientWidth"`
	WindowClientHeight    int16  `parquet:"WindowClientHeight"`
	ClientTimeZone        int16  `parquet:"ClientTimeZone"`
	ClientEventTime       int64  `parquet:"ClientEventTime"`
	SilverlightVersion1   int16  `parquet:"SilverlightVersion1"`
	SilverlightVersion2   int16  `parquet:"SilverlightVersion2"`
	SilverlightVersion3   int32  `parquet:"SilverlightVersion3"`
	SilverlightVersion4   int16  `parquet:"SilverlightVersion4"`
	PageCharset           string `parquet:"PageCharset"`
	CodeVersion           int32  `parquet:"CodeVersion"`
	IsLink                int16  `parquet:"IsLink"`
	IsDownload            int16  `parquet:"IsDownload"`
	IsNotBounce           int16  `parquet:"IsNotBounce"`
	FUniqID               int64  `parquet:"FUniqID"`
	OriginalURL           string `parquet:"OriginalURL"`
	HID                   int32  `parquet:"HID"`
	IsOldCounter          int16  `parquet:"IsOldCounter"`
	IsEvent               int16  `parquet:"IsEvent"`
	IsParameter           int16  `parquet:"IsParameter"`
	DontCountHits         int16  `parquet:"DontCountHits"`
	WithHash              int16  `parquet:"WithHash"`
	HitColor              string `parquet:"HitColor"`
	LocalEventTime        int64  `parquet:"LocalEventTime"`
	Age                   int16  `parquet:"Age"`
	Sex                   int16  `parquet:"Sex"`
	Income                int16  `parquet:"Income"`
	Interests             int16  `parquet:"Interests"`
	Robotness             int16  `parquet:"Robotness"`
	RemoteIP              int32  `parquet:"RemoteIP"`
	WindowName            int32  `parquet:"WindowName"`
	OpenerName            int32  `parquet:"OpenerName"`
	HistoryLength         int16  `parquet:"HistoryLength"`
	BrowserLanguage       string `parquet:"BrowserLanguage"`
	BrowserCountry        string `parquet:"BrowserCountry"`
	SocialNetwork         string `parquet:"SocialNetwork"`
	SocialAction          string `parquet:"SocialAction"`
	HTTPError             int16  `parquet:"HTTPError"`
	SendTiming            int32  `parquet:"SendTiming"`
	DNSTiming             int32  `parquet:"DNSTiming"`
	ConnectTiming         int32  `parquet:"ConnectTiming"`
	ResponseStartTiming   int32  `parquet:"ResponseStartTiming"`
	ResponseEndTiming     int32  `parquet:"ResponseEndTiming"`
	FetchTiming           int32  `parquet:"FetchTiming"`
	SocialSourceNetworkID int16  `parquet:"SocialSourceNetworkID"`
	SocialSourcePage      string `parquet:"SocialSourcePage"`
	ParamPrice            int64  `parquet:"ParamPrice"`
	ParamOrderID          string `parquet:"ParamOrderID"`
	ParamCurrency         string `parquet:"ParamCurrency"`
	ParamCurrencyID       int16  `parquet:"ParamCurrencyID"`
	OpenstatServiceName   string `parquet:"OpenstatServiceName"`
	OpenstatCampaignID    string `parquet:"OpenstatCampaignID"`
	OpenstatAdID          string `parquet:"OpenstatAdID"`
	OpenstatSourceID      string `parquet:"OpenstatSourceID"`
	UTMSource             string `parquet:"UTMSource"`
	UTMMedium             string `parquet:"UTMMedium"`
	UTMCampaign           string `parquet:"UTMCampaign"`
	UTMContent            string `parquet:"UTMContent"`
	UTMTerm               string `parquet:"UTMTerm"`
	FromTag               string `parquet:"FromTag"`
	HasGCLID              int16  `parquet:"HasGCLID"`
	RefererHash           int64  `parquet:"RefererHash"`
	URLHash               int64  `parquet:"URLHash"`
	CLID                  int32  `parquet:"CLID"`
}

type clickbenchFixtureStats struct {
	totalRows          int64
	sumResolutionWidth int64
	q22Count           int64
	topURL             string
	topURLCount        int64
	q18TopUserID       int64
	q18TopMinute       int64
	q18TopPhrase       string
	q18TopCount        int64
	q42MinBucket       string
	q42MinBucketCount  int64
}

func writeClickBenchSyntheticParquet(t *testing.T, path string) clickbenchFixtureStats {
	t.Helper()
	const (
		numRowGroups = 4
		rowsPerGroup = 60
		totalRows    = numRowGroups * rowsPerGroup
	)
	day20130701 := int32(time.Date(2013, 7, 1, 0, 0, 0, 0, time.UTC).Unix() / 86400)
	day20130714 := int32(time.Date(2013, 7, 14, 0, 0, 0, 0, time.UTC).Unix() / 86400)
	day20130715 := int32(time.Date(2013, 7, 15, 0, 0, 0, 0, time.UTC).Unix() / 86400)
	baseTS20130714 := time.Date(2013, 7, 14, 12, 17, 0, 0, time.UTC).Unix()

	const (
		targetUserID      int64 = 435090932899640449
		targetRefererHash int64 = 3594120000172545465
		targetURLHash     int64 = 2868770270353813622
	)

	stats := clickbenchFixtureStats{
		totalRows:    totalRows,
		topURL:       "https://news.example.org/google-story",
		q18TopUserID: targetUserID,
		q18TopMinute: 17,
		q18TopPhrase: "treedb clickbench",
		q42MinBucket: "2013-07-14 12:17:00",
	}

	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create %s: %v", path, err)
	}
	defer func() { _ = f.Close() }()
	w := parquet.NewGenericWriter[clickbenchParquetRow](f)

	for g := 0; g < numRowGroups; g++ {
		rows := make([]clickbenchParquetRow, rowsPerGroup)
		for j := 0; j < rowsPerGroup; j++ {
			idx := g*rowsPerGroup + j
			resW := int16(1280 + (idx%5)*160)
			stats.sumResolutionWidth += int64(resW)

			// Default values across diverse counters, dates, users, and URLs.
			counterID := int32(10 + (idx % 7))
			eventDate := day20130701 + int32(idx%31)
			eventTime := time.Date(2013, 7, 1+idx%28, idx%24, (idx*3)%60, idx%60, 0, time.UTC).Unix()
			userID := int64(100000 + (idx % 37))
			url := fmt.Sprintf("https://site%d.example.net/page/%d", idx%5, idx%11)
			title := fmt.Sprintf("Article %d", idx%13)
			referer := fmt.Sprintf("https://www.ref%d.example.com/landing/%d", idx%7, idx)
			searchPhrase := ""
			if idx%3 != 0 {
				searchPhrase = fmt.Sprintf("phrase_%d", idx%9)
			}
			advEngineID := int16(idx % 4)
			traficSource := int16(idx % 7)
			searchEngine := int16(idx % 3)
			isRefresh := int16(0)
			if idx%11 == 0 {
				isRefresh = 1
			}
			dontCount := int16(0)
			if idx%13 == 0 {
				dontCount = 1
			}
			isLink := int16(idx % 2)
			isDownload := int16(0)
			refererHash := int64(5000 + idx)
			urlHash := int64(9000 + idx)
			mobileModel := ""
			if idx%4 == 0 {
				mobileModel = fmt.Sprintf("Model-%d", idx%3)
			}

			// Dominant cohort (40 rows): exercises Q18, Q19, Q20, Q22, Q28, Q34, Q36-Q42 deterministically.
			if idx < 40 {
				counterID = 62
				eventDate = day20130714
				eventTime = baseTS20130714 + int64(idx%30) // all in 2013-07-14 12:17:xx
				userID = targetUserID
				url = stats.topURL // matches '%google%' and NOT '%.google.%'
				title = "About Google Analytics"
				referer = "https://www.example.com/search/clickbench"
				searchPhrase = stats.q18TopPhrase
				advEngineID = 2
				traficSource = 6
				searchEngine = 0
				isRefresh = 0
				dontCount = 0
				isLink = 1
				isDownload = 0
				refererHash = targetRefererHash
				urlHash = targetURLHash
				stats.q22Count++
				stats.topURLCount++
				stats.q18TopCount++
				stats.q42MinBucketCount++
			} else if idx < 55 {
				// Secondary cohort with '.google.' URL: included in Q20/Q21, excluded from Q22.
				counterID = 62
				eventDate = day20130715
				eventTime = baseTS20130714 + 86400 + int64(idx)
				url = "https://www.google.com/search?q=treedb"
				title = "Google Search Results"
				referer = "http://sub.partner.org/ref/page"
				searchPhrase = "google query"
				traficSource = -1
				searchEngine = 0
				advEngineID = 0
				isRefresh = 0
				dontCount = 0
			}

			rows[j] = clickbenchParquetRow{
				WatchID:               int64(1_000_000 + idx),
				JavaEnable:            1,
				Title:                 title,
				GoodEvent:             1,
				EventTime:             eventTime,
				EventDate:             eventDate,
				CounterID:             counterID,
				ClientIP:              int32(167772160 + (idx % 19)),
				RegionID:              int32(100 + (idx % 8)),
				UserID:                userID,
				CounterClass:          1,
				OS:                    int16(idx % 6),
				UserAgent:             int16(idx % 12),
				URL:                   url,
				Referer:               referer,
				IsRefresh:             isRefresh,
				RefererCategoryID:     int16(idx % 5),
				RefererRegionID:       int32(200 + idx%5),
				URLCategoryID:         int16(idx % 5),
				URLRegionID:           int32(300 + idx%5),
				ResolutionWidth:       resW,
				ResolutionHeight:      1080,
				ResolutionDepth:       24,
				FlashMajor:            11,
				FlashMinor:            2,
				FlashMinor2:           "r202",
				NetMajor:              4,
				NetMinor:              0,
				UserAgentMajor:        28,
				UserAgentMinor:        "0a",
				CookieEnable:          1,
				JavascriptEnable:      1,
				IsMobile:              int16(idx % 2),
				MobilePhone:           int16(idx % 3),
				MobilePhoneModel:      mobileModel,
				Params:                "k=v",
				IPNetworkID:           int32(500 + idx%10),
				TraficSourceID:        traficSource,
				SearchEngineID:        searchEngine,
				SearchPhrase:          searchPhrase,
				AdvEngineID:           advEngineID,
				IsArtifical:           0,
				WindowClientWidth:     1200,
				WindowClientHeight:    800,
				ClientTimeZone:        0,
				ClientEventTime:       eventTime,
				SilverlightVersion1:   5,
				SilverlightVersion2:   1,
				SilverlightVersion3:   20125,
				SilverlightVersion4:   0,
				PageCharset:           "utf-8",
				CodeVersion:           42,
				IsLink:                isLink,
				IsDownload:            isDownload,
				IsNotBounce:           1,
				FUniqID:               int64(7_000_000 + idx),
				OriginalURL:           url,
				HID:                   int32(idx),
				IsOldCounter:          0,
				IsEvent:               1,
				IsParameter:           0,
				DontCountHits:         dontCount,
				WithHash:              1,
				HitColor:              "R",
				LocalEventTime:        eventTime,
				Age:                   30,
				Sex:                   1,
				Income:                3,
				Interests:             7,
				Robotness:             0,
				RemoteIP:              int32(167772160 + idx),
				WindowName:            1,
				OpenerName:            0,
				HistoryLength:         4,
				BrowserLanguage:       "en",
				BrowserCountry:        "US",
				SocialNetwork:         "",
				SocialAction:          "",
				HTTPError:             200,
				SendTiming:            10,
				DNSTiming:             5,
				ConnectTiming:         15,
				ResponseStartTiming:   25,
				ResponseEndTiming:     45,
				FetchTiming:           50,
				SocialSourceNetworkID: 0,
				SocialSourcePage:      "",
				ParamPrice:            int64(idx * 100),
				ParamOrderID:          "",
				ParamCurrency:         "USD",
				ParamCurrencyID:       1,
				OpenstatServiceName:   "",
				OpenstatCampaignID:    "",
				OpenstatAdID:          "",
				OpenstatSourceID:      "",
				UTMSource:             "organic",
				UTMMedium:             "web",
				UTMCampaign:           "cb",
				UTMContent:            "",
				UTMTerm:               "",
				FromTag:               "",
				HasGCLID:              0,
				RefererHash:           refererHash,
				URLHash:               urlHash,
				CLID:                  0,
			}
		}
		if _, err := w.Write(rows); err != nil {
			t.Fatalf("parquet Write group %d: %v", g, err)
		}
		if err := w.Flush(); err != nil {
			t.Fatalf("parquet Flush group %d: %v", g, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("parquet Close: %v", err)
	}
	return stats
}

func startClickBenchDurablePGWireServer(t *testing.T, dbDir, rootDir string) (*collections.CollectionManager, string, func()) {
	t.Helper()
	opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dbDir)
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog(%s): %v", dbDir, err)
	}
	mgr := collections.NewCollectionManager(backend)
	srv := New(mgr, Config{
		DefaultEngine:     "column",
		AllowCopyFromFile: true,
		CopyFromRoots:     []string{rootDir},
		MaxMemoryBytes:    256 << 20,
	})
	ln, err := srv.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("srv.Listen: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()

	var once sync.Once
	stop := func() {
		once.Do(func() {
			if err := srv.Close(); err != nil {
				t.Errorf("srv.Close: %v", err)
			}
			if err := <-done; err != nil && !errors.Is(err, net.ErrClosed) {
				t.Errorf("srv.Serve: %v", err)
			}
			if err := mgr.Close(); err != nil {
				t.Errorf("mgr.Close: %v", err)
			}
			if err := cleanup(); err != nil {
				t.Errorf("cleanup backend: %v", err)
			}
		})
	}
	t.Cleanup(stop)
	return mgr, ln.Addr().String(), stop
}

func clickbenchPGSimpleQuery(t *testing.T, c *pgClient, sqlStr string) (tag string, rows [][]string, errCode, errMsg string) {
	t.Helper()
	payload := append([]byte(sqlStr), 0)
	if err := c.writeMsg(msgQuery, payload); err != nil {
		t.Fatalf("write Query: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush Query: %v", err)
	}
	for {
		typ, body, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg: %v", err)
		}
		switch typ {
		case respRowDescription:
		case respDataRow:
			nCols := int(body[0])<<8 | int(body[1])
			off := 2
			row := make([]string, nCols)
			for i := 0; i < nCols; i++ {
				l := int(int32(body[off])<<24 | int32(body[off+1])<<16 | int32(body[off+2])<<8 | int32(body[off+3]))
				off += 4
				if l < 0 {
					row[i] = "<NULL>"
				} else {
					row[i] = string(body[off : off+l])
					off += l
				}
			}
			rows = append(rows, row)
		case respCommandComplete:
			tag = strings.TrimRight(string(body), "\x00")
		case respError:
			for i := 0; i < len(body) && body[i] != 0; {
				field := body[i]
				i++
				end := bytes.IndexByte(body[i:], 0)
				if end < 0 {
					break
				}
				val := string(body[i : i+end])
				i += end + 1
				switch field {
				case 'C':
					errCode = val
				case 'M':
					errMsg = val
				}
			}
		case respReadyForQuery:
			return tag, rows, errCode, errMsg
		}
	}
}

func TestClickBench_PGWire_CopyParquetCompactReopenAndAll43Queries(t *testing.T) {
	if len(clickbenchE2EQueries) != 43 {
		t.Fatalf("expected 43 ClickBench queries, got %d", len(clickbenchE2EQueries))
	}

	tmpDir := t.TempDir()
	dbDir := filepath.Join(tmpDir, "db")
	parquetPath := filepath.Join(tmpDir, "hits.parquet")
	fixture := writeClickBenchSyntheticParquet(t, parquetPath)

	// Phase 1: Start durable pgwire server, CREATE TABLE hits, COPY ... (FORMAT parquet, COMPACT true).
	mgr1, addr1, stop1 := startClickBenchDurablePGWireServer(t, dbDir, tmpDir)
	cli1 := dialPG(t, "tcp", addr1, false)

	_, _, code, msg := clickbenchPGSimpleQuery(t, cli1, clickbenchE2ECreateTableSQL)
	if code != "" {
		cli1.close()
		t.Fatalf("CREATE TABLE hits failed: %s %s", code, msg)
	}

	copySQL := fmt.Sprintf(`COPY hits FROM '%s' (FORMAT parquet, WORKERS 1, BATCH_SIZE 60, COMPACT true)`, parquetPath)
	tag, _, code, msg := clickbenchPGSimpleQuery(t, cli1, copySQL)
	if code != "" {
		cli1.close()
		t.Fatalf("COPY hits failed: %s %s", code, msg)
	}
	wantTag := fmt.Sprintf("COPY %d", fixture.totalRows)
	if tag != wantTag {
		cli1.close()
		t.Fatalf("COPY command tag = %q, want %q", tag, wantTag)
	}

	// Verify in-COPY compaction consolidated the 4 L0 row-group batches into 1 sorted L1 part.
	col1, err := mgr1.OpenCollection("hits")
	if err != nil {
		cli1.close()
		t.Fatalf("OpenCollection(hits): %v", err)
	}
	parts1, err := col1.InspectTypedColumnPartMetadata(context.Background())
	if err != nil {
		cli1.close()
		t.Fatalf("InspectTypedColumnPartMetadata: %v", err)
	}
	if len(parts1) != 1 || parts1[0].Rows != int(fixture.totalRows) || !parts1[0].HasFullMinMax {
		cli1.close()
		t.Fatalf("expected 1 compacted L1 part with %d rows and HasFullMinMax=true, got %+v", fixture.totalRows, parts1)
	}

	// Cleanly close client & server to verify durable cold reopen against the same DB dir.
	cli1.close()
	stop1()

	// Phase 2: Cold restart against the exact same on-disk TreeDB dir and run all 43 ClickBench queries.
	mgr2, addr2, _ := startClickBenchDurablePGWireServer(t, dbDir, tmpDir)
	col2, err := mgr2.OpenCollection("hits")
	if err != nil {
		t.Fatalf("reopen OpenCollection(hits): %v", err)
	}
	parts2, err := col2.InspectTypedColumnPartMetadata(context.Background())
	if err != nil {
		t.Fatalf("reopen InspectTypedColumnPartMetadata: %v", err)
	}
	if len(parts2) != 1 || parts2[0].Rows != int(fixture.totalRows) {
		t.Fatalf("reopened compacted L1 parts mismatch: %+v", parts2)
	}

	cli2 := dialPG(t, "tcp", addr2, false)
	defer cli2.close()

	results := make([][][]string, len(clickbenchE2EQueries))
	for qi, q := range clickbenchE2EQueries {
		_, rows, qCode, qMsg := clickbenchPGSimpleQuery(t, cli2, q)
		if qCode != "" {
			t.Fatalf("ClickBench Q%d failed over pgwire: SQLSTATE=%s msg=%s\nSQL: %s", qi, qCode, qMsg, q)
		}
		results[qi] = rows
	}

	// Verify key query outputs deterministically:
	// Q0: COUNT(*) == totalRows
	if len(results[0]) != 1 || len(results[0][0]) != 1 || results[0][0][0] != strconv.FormatInt(fixture.totalRows, 10) {
		t.Fatalf("Q0 COUNT(*) = %v, want [[%d]]", results[0], fixture.totalRows)
	}

	// Q18: extract(minute FROM EventTime) top group
	if len(results[18]) == 0 || len(results[18][0]) != 4 {
		t.Fatalf("Q18 unexpected shape: %v", results[18])
	}
	if results[18][0][0] != strconv.FormatInt(fixture.q18TopUserID, 10) ||
		results[18][0][1] != strconv.FormatInt(fixture.q18TopMinute, 10) ||
		results[18][0][2] != fixture.q18TopPhrase ||
		results[18][0][3] != strconv.FormatInt(fixture.q18TopCount, 10) {
		t.Fatalf("Q18 top row = %v, want [%d %d %s %d]",
			results[18][0], fixture.q18TopUserID, fixture.q18TopMinute, fixture.q18TopPhrase, fixture.q18TopCount)
	}

	// Q22: Title LIKE '%Google%' AND URL NOT LIKE '%.google.%'
	if len(results[22]) != 1 || len(results[22][0]) != 5 {
		t.Fatalf("Q22 unexpected rows: %v", results[22])
	}
	if results[22][0][0] != fixture.q18TopPhrase ||
		results[22][0][1] != fixture.topURL ||
		results[22][0][3] != strconv.FormatInt(fixture.q22Count, 10) {
		t.Fatalf("Q22 row = %v, want phrase=%q url=%q count=%d",
			results[22][0], fixture.q18TopPhrase, fixture.topURL, fixture.q22Count)
	}

	// Q23: SELECT * returns all 105 columns
	if len(results[23]) != 10 || len(results[23][0]) != 105 {
		t.Fatalf("Q23 shape = %dx%d, want 10x105", len(results[23]), len(results[23][0]))
	}

	// Q29: 90-column SUM(ResolutionWidth + k)
	if len(results[29]) != 1 || len(results[29][0]) != 90 {
		t.Fatalf("Q29 shape = %dx%d, want 1x90", len(results[29]), len(results[29][0]))
	}
	for k := 0; k < 90; k++ {
		want := strconv.FormatInt(fixture.sumResolutionWidth+int64(k)*fixture.totalRows, 10)
		if results[29][0][k] != want {
			t.Fatalf("Q29 col %d = %q, want %q", k, results[29][0][k], want)
		}
	}

	// Q34: SELECT 1, URL, COUNT(*) AS c FROM hits GROUP BY 1, URL ORDER BY c DESC LIMIT 10
	if len(results[34]) == 0 || len(results[34][0]) != 3 {
		t.Fatalf("Q34 unexpected rows: %v", results[34])
	}
	if results[34][0][0] != "1" || results[34][0][1] != fixture.topURL || results[34][0][2] != strconv.FormatInt(fixture.topURLCount, 10) {
		t.Fatalf("Q34 top row = %v, want [1 %s %d]", results[34][0], fixture.topURL, fixture.topURLCount)
	}

	// Q28 semantic check (same REGEXP_REPLACE expression without HAVING > 100000 threshold):
	q28Check := "SELECT REGEXP_REPLACE(Referer, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS k, COUNT(*) AS c FROM hits WHERE Referer <> '' GROUP BY k ORDER BY c DESC LIMIT 1"
	_, q28Rows, q28Code, q28Msg := clickbenchPGSimpleQuery(t, cli2, q28Check)
	if q28Code != "" {
		t.Fatalf("Q28 REGEXP_REPLACE semantic check failed: %s %s", q28Code, q28Msg)
	}
	if len(q28Rows) != 1 || len(q28Rows[0]) != 2 || q28Rows[0][0] != "example.com" || q28Rows[0][1] != strconv.FormatInt(fixture.q22Count, 10) {
		t.Fatalf("Q28 REGEXP_REPLACE top domain = %v, want [[example.com %d]]", q28Rows, fixture.q22Count)
	}

	// Q42 semantic check (same DATE_TRUNC('minute', EventTime) query without OFFSET 1000):
	q42Check := "SELECT DATE_TRUNC('minute', EventTime) AS M, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-14' AND EventDate <= '2013-07-15' AND IsRefresh = 0 AND DontCountHits = 0 GROUP BY DATE_TRUNC('minute', EventTime) ORDER BY DATE_TRUNC('minute', EventTime) LIMIT 10"
	_, q42Rows, q42Code, q42Msg := clickbenchPGSimpleQuery(t, cli2, q42Check)
	if q42Code != "" {
		t.Fatalf("Q42 DATE_TRUNC semantic check failed: %s %s", q42Code, q42Msg)
	}
	if len(q42Rows) == 0 || len(q42Rows[0]) != 2 || !strings.HasPrefix(q42Rows[0][0], fixture.q42MinBucket) || q42Rows[0][1] != strconv.FormatInt(fixture.q42MinBucketCount, 10) {
		t.Fatalf("Q42 DATE_TRUNC first bucket = %v, want prefix %q with count %d", q42Rows, fixture.q42MinBucket, fixture.q42MinBucketCount)
	}

	// Verify COPY FROM file inside an explicit transaction fails cleanly with SQLSTATE 0A000.
	_, _, beginCode, beginMsg := clickbenchPGSimpleQuery(t, cli2, "BEGIN")
	if beginCode != "" {
		t.Fatalf("BEGIN failed: %s %s", beginCode, beginMsg)
	}
	_, _, txCopyCode, _ := clickbenchPGSimpleQuery(t, cli2, copySQL)
	if txCopyCode != SQLStateFeatureNotSupported {
		t.Fatalf("COPY inside BEGIN: SQLSTATE=%q, want %q", txCopyCode, SQLStateFeatureNotSupported)
	}
	_, _, rbCode, rbMsg := clickbenchPGSimpleQuery(t, cli2, "ROLLBACK")
	if rbCode != "" {
		t.Fatalf("ROLLBACK failed: %s %s", rbCode, rbMsg)
	}
}

func TestClickBench_PGWire_MaxMemoryBytesConfigPrecedence(t *testing.T) {
	// 1. Explicit Config.MaxMemoryBytes > 0 takes precedence over Config.SQLOptions.
	envOverride := startTestServer(t, Config{
		SQLOptions:     []tdbsql.Option{tdbsql.WithMaxMemoryBytes(16 << 20)},
		MaxMemoryBytes: 96 << 20,
	})
	c1 := dialPG(t, "tcp", envOverride.addr, false)
	defer c1.close()
	_, rows1, code1, msg1 := clickbenchPGSimpleQuery(t, c1, `SELECT current_setting('max_memory_bytes')`)
	if code1 != "" {
		t.Fatalf("current_setting (override): %s %s", code1, msg1)
	}
	wantOverride := strconv.FormatInt(96<<20, 10)
	if len(rows1) != 1 || len(rows1[0]) != 1 || rows1[0][0] != wantOverride {
		t.Fatalf("override max_memory_bytes=%v want [[%s]]", rows1, wantOverride)
	}

	// 2. Config.MaxMemoryBytes <= 0 preserves Config.SQLOptions.
	envPreserve := startTestServer(t, Config{
		SQLOptions:     []tdbsql.Option{tdbsql.WithMaxMemoryBytes(32 << 20)},
		MaxMemoryBytes: 0,
	})
	c2 := dialPG(t, "tcp", envPreserve.addr, false)
	defer c2.close()
	_, rows2, code2, msg2 := clickbenchPGSimpleQuery(t, c2, `SELECT current_setting('max_memory_bytes')`)
	if code2 != "" {
		t.Fatalf("current_setting (preserve): %s %s", code2, msg2)
	}
	wantPreserve := strconv.FormatInt(32<<20, 10)
	if len(rows2) != 1 || len(rows2[0]) != 1 || rows2[0][0] != wantPreserve {
		t.Fatalf("preserve max_memory_bytes=%v want [[%s]]", rows2, wantPreserve)
	}
}
