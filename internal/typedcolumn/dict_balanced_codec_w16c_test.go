package typedcolumn

import (
	"bytes"
	"fmt"
	"sort"
	"testing"

	"github.com/tree-db/minlz"
	"treedb.dev/internal/compresspolicy"
)

func makeW16CRealisticURLDict(targetRawBytes int) []string {
	domains := []string{
		"http://news.example-media.ru", "http://market.yandex-like.ru", "http://shop.global-store.com",
		"http://forum.auto-club.org", "http://blog.tech-notes.net", "http://portal.city-guide.info",
		"http://catalog.electronics-hub.ru", "http://travel.booking-site.com", "http://video.stream-portal.tv",
		"http://jobs.career-board.ru", "http://realty.home-finder.org", "http://finance.bank-rates.net",
		"http://sport.match-center.com", "http://music.audio-cloud.io", "http://games.play-zone.gg",
		"http://weather.forecast-24.ru", "http://maps.route-nav.org", "http://recipes.cook-book.com",
		"http://health.med-info.ru", "http://edu.courses-online.org", "http://cars.dealer-auto.ru",
		"http://movies.cinema-db.net", "http://books.read-lib.org", "http://photo.gallery-host.com",
	}
	sections := []string{
		"news", "catalog", "product", "article", "search", "forum/topic", "category",
		"reviews", "gallery", "video", "archive/2013/07", "user/profile", "item", "page",
	}
	slugWords := []string{
		"review", "price", "moscow", "spb", "buy", "online", "free", "download", "watch", "photo",
		"new", "best", "top", "guide", "manual", "android", "iphone", "laptop", "camera", "car",
		"hotel", "ticket", "weather", "recipe", "movie", "music", "game", "sport", "football", "news",
		"discount", "sale", "delivery", "credit", "bank", "house", "flat", "rent", "work", "vacancy",
	}
	params := []string{"utm_source", "utm_medium", "ref", "from", "page", "sort", "cid", "yclid", "gclid", "sid"}

	seen := make(map[string]struct{}, targetRawBytes/70)
	out := make([]string, 0, targetRawBytes/70)
	state := uint64(0x243f6a8885a308d3)
	rawBytes := 0
	for i := 0; rawBytes < targetRawBytes; i++ {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		// Zipf-like domain skew (top domains hit more often, plus long tail).
		var dom string
		if (state & 3) != 0 {
			dom = domains[(state>>2)%8]
		} else if (state & 15) != 0 {
			dom = domains[(state>>4)%uint64(len(domains))]
		} else {
			dom = fmt.Sprintf("http://sub%d.site-%04d.example.org", (state>>8)%12, (state>>16)%2500)
		}
		sec := sections[(state>>20)%uint64(len(sections))]
		w1 := slugWords[(state>>24)%uint64(len(slugWords))]
		w2 := slugWords[(state>>30)%uint64(len(slugWords))]
		w3 := slugWords[(state>>36)%uint64(len(slugWords))]
		p1 := params[(state>>42)%uint64(len(params))]
		p2 := params[(state>>48)%uint64(len(params))]
		var u string
		switch state % 5 {
		case 0:
			u = fmt.Sprintf("%s/%s/%s-%s-%d.html?%s=%s&%s=%x", dom, sec, w1, w2, i, p1, w3, p2, (state>>12)&0xfffff)
		case 1:
			u = fmt.Sprintf("%s/%s/%d/%s_%s/?%s=%d&pos=%d", dom, sec, (state>>10)%50000, w1, w3, p1, (state>>28)&0xfff, i%100)
		case 2:
			u = fmt.Sprintf("%s/%s/%s/%s-%s-%s-%07d", dom, sec, w1, w2, w3, w1, i)
		case 3:
			u = fmt.Sprintf("%s/?q=%s+%s&%s=%x&t=%d", dom, w1, w2, p1, state&0xffffffff, 1372636800+i%864000)
		default:
			u = fmt.Sprintf("%s/%s/id%08d/%s.php?%s=%s&sid=%012x", dom, sec, i, w2, p2, w1, state&0xffffffffffff)
		}
		if _, dup := seen[u]; dup {
			continue
		}
		seen[u] = struct{}{}
		out = append(out, u)
		rawBytes += 4 + len(u)
	}
	sort.Strings(out)
	return out
}

func makeW16CRealisticTitleDict(targetRawBytes int) []string {
	adjectives := []string{
		"Новый", "Лучший", "Быстрый", "Дешевый", "Популярный", "Официальный", "Бесплатный", "Полный",
		"Breaking", "Latest", "Complete", "Official", "Modern", "Cheap", "Top", "Daily",
		"Красный", "Большой", "Умный", "Свежий", "Главный", "Специальный", "Премиум", "Надежный",
	}
	nouns := []string{
		"обзор", "каталог", "магазин", "новости", "форум", "отзывы", "цены", "доставка",
		"телефон", "ноутбук", "автомобиль", "квартира", "рецепт", "фильм", "музыка", "игра",
		"guide", "review", "price", "store", "forum", "weather", "forecast", "ticket",
		"hotel", "camera", "laptop", "mobile", "server", "router", "tablet", "watch",
	}
	cities := []string{
		"Москва", "Санкт-Петербург", "Новосибирск", "Екатеринбург", "Казань", "Нижний Новгород",
		"London", "Berlin", "New York", "Tokyo", "Paris", "Prague",
	}
	suffixes := []string{
		" — Новости дня", " | Интернет-магазин", " - Отзывы и цены", " :: Форум",
		" - Official Site", " | Online Catalog", " — Бесплатно онлайн", " (2013)",
	}

	seen := make(map[string]struct{}, targetRawBytes/60)
	out := make([]string, 0, targetRawBytes/60)
	state := uint64(0x13198a2e03707344)
	rawBytes := 0
	for i := 0; rawBytes < targetRawBytes; i++ {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		a := adjectives[state%uint64(len(adjectives))]
		n1 := nouns[(state>>8)%uint64(len(nouns))]
		n2 := nouns[(state>>16)%uint64(len(nouns))]
		c := cities[(state>>24)%uint64(len(cities))]
		s := suffixes[(state>>32)%uint64(len(suffixes))]
		title := fmt.Sprintf("%s %s %s %s #%d%s", a, n1, n2, c, i, s)
		if _, dup := seen[title]; dup {
			continue
		}
		seen[title] = struct{}{}
		out = append(out, title)
		rawBytes += 4 + len(title)
	}
	sort.Strings(out)
	return out
}

func makeW16CRealisticSearchPhraseDict(targetRawBytes int) []string {
	terms := []string{
		"купить", "скачать", "смотреть", "онлайн", "бесплатно", "цена", "отзывы", "фото",
		"погода", "новости", "работа", "авто", "телефон", "ноутбук", "квартира", "рецепт",
		"москва", "спб", "киев", "минск", "казань", "самара", "омск", "пермь",
		"download", "free", "online", "movie", "music", "game", "price", "review",
		"samsung", "apple", "iphone", "sony", "asus", "lenovo", "bosch", "toyota",
		"ford", "bmw", "audi", "nokia", "lg", "canon", "nikon", "philips",
	}
	seen := make(map[string]struct{}, targetRawBytes/30)
	out := make([]string, 0, targetRawBytes/30)
	state := uint64(0xa4093822299f31d0)
	rawBytes := 0
	for i := 0; rawBytes < targetRawBytes; i++ {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		t1 := terms[state%uint64(len(terms))]
		t2 := terms[(state>>8)%uint64(len(terms))]
		t3 := terms[(state>>16)%uint64(len(terms))]
		var q string
		switch state % 3 {
		case 0:
			q = fmt.Sprintf("%s %s %d", t1, t2, i%100000)
		case 1:
			q = fmt.Sprintf("%s %s %s %04d", t1, t2, t3, i%10000)
		default:
			q = fmt.Sprintf("%s %s %s model-%d", t1, t3, t2, i)
		}
		if _, dup := seen[q]; dup {
			continue
		}
		seen[q] = struct{}{}
		out = append(out, q)
		rawBytes += 4 + len(q)
	}
	sort.Strings(out)
	return out
}

// makeW16CHighEntropyWebURLDict models real web URLs/Referers with large domain
// + path diversity, unique slugs/hex/base64/percent-encoded query parameters,
// where shared prefixes shrink raw size by ~35-55% AND suffixes retain genuine
// ASCII/UTF-8 character entropy (unlike small toy vocabularies).
func makeW16CHighEntropyWebURLDict(targetRawBytes int) []string {
	tlds := []string{".ru", ".com", ".org", ".net", ".info", ".su", ".ua", ".by", ".kz", ".de", ".uk", ".io"}
	paths := []string{
		"news", "catalog", "product", "item", "article", "forum/viewtopic.php", "search",
		"goods", "auto", "realty", "video/watch", "photo/album", "users", "blog/post",
		"wiki", "shop/category", "index.php", "page", "offer", "board",
	}
	alphaLower := "abcdefghijklmnopqrstuvwxyz0123456789"
	alphaB64 := "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-"
	hexChars := "0123456789ABCDEF"

	// Build a 4096-word pseudo-natural vocabulary with Zipf-like character frequencies.
	vocab := make([]string, 4096)
	st := uint64(0x517cc1b727220a95)
	vowels := "aeiouyaeiou"
	cons := "bcdfghjklmnpqrstvwxzrstln"
	for i := range vocab {
		st ^= st << 13
		st ^= st >> 7
		st ^= st << 17
		wlen := 4 + int(st%8)
		b := make([]byte, wlen)
		for k := 0; k < wlen; k++ {
			st ^= st << 13
			st ^= st >> 7
			st ^= st << 17
			if k%2 == 0 {
				b[k] = cons[st%uint64(len(cons))]
			} else {
				b[k] = vowels[st%uint64(len(vowels))]
			}
		}
		vocab[i] = string(b)
	}

	// Build 1200 distinct domains (Zipf-skewed: top 40 take ~60%, rest long tail).
	domains := make([]string, 1200)
	for i := range domains {
		st ^= st << 13
		st ^= st >> 7
		st ^= st << 17
		domains[i] = fmt.Sprintf("http://%s.%s%s", vocab[st%4096], vocab[(st>>12)%4096], tlds[(st>>24)%uint64(len(tlds))])
	}

	seen := make(map[string]struct{}, targetRawBytes/90)
	out := make([]string, 0, targetRawBytes/90)
	rawBytes := 0
	var buf [256]byte
	for i := 0; rawBytes < targetRawBytes; i++ {
		st ^= st << 13
		st ^= st >> 7
		st ^= st << 17
		var dom string
		if st%10 < 6 {
			dom = domains[(st>>4)%40]
		} else {
			dom = domains[(st>>4)%uint64(len(domains))]
		}
		p := paths[(st>>16)%uint64(len(paths))]
		w1 := vocab[(st>>24)%4096]
		w2 := vocab[(st>>36)%4096]
		// Add realistic diverse query token (mix of randomish chars, numbers, %XX encoding).
		tokLen := 12 + int((st>>48)%20)
		for k := 0; k < tokLen; k++ {
			st ^= st << 13
			st ^= st >> 7
			st ^= st << 17
			if (st & 7) == 0 {
				buf[k] = alphaB64[st%uint64(len(alphaB64))]
			} else {
				buf[k] = alphaLower[st%uint64(len(alphaLower))]
			}
		}
		var u string
		switch i % 4 {
		case 0:
			u = fmt.Sprintf("%s/%s/%s-%s-%d.html?ref=%s&sid=%s", dom, p, w1, w2, st%999999, vocab[(st>>8)%4096], string(buf[:tokLen]))
		case 1:
			// Percent-encoded UTF-8 query parameter (very common in Referer / Search URLs).
			pct := make([]byte, 0, 36)
			for k := 0; k < 6; k++ {
				st ^= st << 13
				st ^= st >> 7
				st ^= st << 17
				pct = append(pct, '%', 'D', '0', '%', hexChars[8+(st&3)], hexChars[(st>>4)&15])
			}
			u = fmt.Sprintf("%s/%s?text=%s&lr=%d&clid=%d&p=%s", dom, p, string(pct), 1+(st%300), 100000+(st%900000), string(buf[:10]))
		case 2:
			u = fmt.Sprintf("%s/%s/%d/%s/%s_%s?utm_campaign=%s&id=%d", dom, p, (st>>8)%200000, w1, w2, string(buf[:8]), string(buf[8:tokLen]), i)
		default:
			u = fmt.Sprintf("%s/%s/%s-%s?from=%s&t=%d&h=%s", dom, p, w1, string(buf[:10]), w2, 1372636800+(st%1500000), string(buf[10:tokLen]))
		}
		if _, dup := seen[u]; dup {
			continue
		}
		seen[u] = struct{}{}
		out = append(out, u)
		rawBytes += 4 + len(u)
	}
	sort.Strings(out)
	return out
}

// makeW16CNaturalTitleDict models natural-language multi-word page titles with
// large vocabulary (~8000 words) and moderate prefix sharing (~15-30% raw shrinkage).
func makeW16CNaturalTitleDict(targetRawBytes int) []string {
	st := uint64(0x94d049bb133111eb)
	vowels := "aeiouyaeiou"
	cons := "bcdfghjklmnpqrstvwxzrstln"
	vocab := make([]string, 8192)
	for i := range vocab {
		st ^= st << 13
		st ^= st >> 7
		st ^= st << 17
		wlen := 3 + int(st%9)
		b := make([]byte, wlen)
		for k := 0; k < wlen; k++ {
			st ^= st << 13
			st ^= st >> 7
			st ^= st << 17
			if k%2 == 0 {
				b[k] = cons[st%uint64(len(cons))]
			} else {
				b[k] = vowels[st%uint64(len(vowels))]
			}
		}
		vocab[i] = string(b)
	}
	seen := make(map[string]struct{}, targetRawBytes/65)
	out := make([]string, 0, targetRawBytes/65)
	rawBytes := 0
	for i := 0; rawBytes < targetRawBytes; i++ {
		st ^= st << 13
		st ^= st >> 7
		st ^= st << 17
		// Zipf-skewed leading words so sorted titles share ~15-30% prefixes.
		var w0 string
		if st%10 < 5 {
			w0 = vocab[(st>>4)%128]
		} else {
			w0 = vocab[(st>>4)%8192]
		}
		w1 := vocab[(st>>16)%8192]
		w2 := vocab[(st>>28)%8192]
		w3 := vocab[(st>>40)%8192]
		w4 := vocab[(st>>50)%8192]
		title := fmt.Sprintf("%s %s %s %s - %s (%d)", w0, w1, w2, w3, w4, i%50000)
		if _, dup := seen[title]; dup {
			continue
		}
		seen[title] = struct{}{}
		out = append(out, title)
		rawBytes += 4 + len(title)
	}
	sort.Strings(out)
	return out
}

// makeW16CCyrillicTitleDict models realistic UTF-8 Cyrillic natural-language
// page titles with a large 8192-word vocabulary.
func makeW16CCyrillicTitleDict(targetRawBytes int) []string {
	st := uint64(0x7f4a7c159e3779b9)
	vowels := []rune("аеёиоуыэюяаеиоу")
	cons := []rune("бвгджзклмнпрстфхцчшщнрстлвкмп")
	vocab := make([]string, 8192)
	for i := range vocab {
		st ^= st << 13
		st ^= st >> 7
		st ^= st << 17
		wlen := 4 + int(st%8)
		runes := make([]rune, wlen)
		for k := 0; k < wlen; k++ {
			st ^= st << 13
			st ^= st >> 7
			st ^= st << 17
			if k%2 == 0 {
				runes[k] = cons[st%uint64(len(cons))]
			} else {
				runes[k] = vowels[st%uint64(len(vowels))]
			}
		}
		vocab[i] = string(runes)
	}
	seen := make(map[string]struct{}, targetRawBytes/90)
	out := make([]string, 0, targetRawBytes/90)
	rawBytes := 0
	for i := 0; rawBytes < targetRawBytes; i++ {
		st ^= st << 13
		st ^= st >> 7
		st ^= st << 17
		var w0 string
		if st%10 < 4 {
			w0 = vocab[(st>>4)%256]
		} else {
			w0 = vocab[(st>>4)%8192]
		}
		w1 := vocab[(st>>16)%8192]
		w2 := vocab[(st>>28)%8192]
		w3 := vocab[(st>>40)%8192]
		title := fmt.Sprintf("%s %s %s — %s (%d)", w0, w1, w2, w3, i%100000)
		if _, dup := seen[title]; dup {
			continue
		}
		seen[title] = struct{}{}
		out = append(out, title)
		rawBytes += 4 + len(title)
	}
	sort.Strings(out)
	return out
}

// makeW16CJSONParamsDict models sorted JSON parameter payloads (e.g. analytics
// Params / event metadata strings) with shared JSON key prefixes and high-entropy values.
func makeW16CJSONParamsDict(targetRawBytes int) []string {
	st := uint64(0x3c6ef372fe94f82b)
	keys := []string{"page", "user", "session", "campaign", "referer", "device", "browser", "country", "product", "price", "query", "filter"}
	hex := "0123456789abcdef"
	seen := make(map[string]struct{}, targetRawBytes/100)
	out := make([]string, 0, targetRawBytes/100)
	rawBytes := 0
	var tok [24]byte
	for i := 0; rawBytes < targetRawBytes; i++ {
		st ^= st << 13
		st ^= st >> 7
		st ^= st << 17
		k1 := keys[st%uint64(len(keys))]
		k2 := keys[(st>>8)%uint64(len(keys))]
		k3 := keys[(st>>16)%uint64(len(keys))]
		for j := range tok {
			st ^= st << 13
			st ^= st >> 7
			st ^= st << 17
			tok[j] = hex[st&15]
		}
		s := fmt.Sprintf(`{"%s":%d,"%s":"%s","%s":"%s","ts":%d}`,
			k1, (st>>4)%50000, k2, string(tok[:12]), k3, string(tok[12:24]), 1372636800+i%864000)
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
		rawBytes += 4 + len(s)
	}
	sort.Strings(out)
	return out
}

// makeW16CMinLZCliffDict models a >8 MiB natural-language + alphanumeric ID
// dictionary where front-coding shrinks raw size from ~10 MiB into <=8 MiB
// (entering the MinLZ window) and ZSTD beats MinLZ on the front-coded stream by
// ~11-14% (< 15%), causing blind front-coding (Stage R) to emit Front+MinLZ
// that is significantly LARGER than Dense+ZSTD (Stage P2).
func makeW16CMinLZCliffDict(targetRawBytes int) []string {
	st := uint64(0x6a09e667f3bcc908)
	vowels := "aeiouyaeiou"
	cons := "bcdfghjklmnpqrstvwxzrstln"
	vocab := make([]string, 8192)
	for i := range vocab {
		st ^= st << 13
		st ^= st >> 7
		st ^= st << 17
		wlen := 4 + int(st%7)
		b := make([]byte, wlen)
		for k := 0; k < wlen; k++ {
			st ^= st << 13
			st ^= st >> 7
			st ^= st << 17
			if k%2 == 0 {
				b[k] = cons[st%uint64(len(cons))]
			} else {
				b[k] = vowels[st%uint64(len(vowels))]
			}
		}
		vocab[i] = string(b)
	}
	hex := "0123456789abcdef"
	seen := make(map[string]struct{}, targetRawBytes/70)
	out := make([]string, 0, targetRawBytes/70)
	rawBytes := 0
	var tok [10]byte
	for i := 0; rawBytes < targetRawBytes; i++ {
		st ^= st << 13
		st ^= st >> 7
		st ^= st << 17
		var w0 string
		if st%10 < 6 {
			w0 = vocab[(st>>4)%96]
		} else {
			w0 = vocab[(st>>4)%8192]
		}
		w1 := vocab[(st>>16)%8192]
		w2 := vocab[(st>>28)%8192]
		w3 := vocab[(st>>40)%8192]
		for k := range tok {
			st ^= st << 13
			st ^= st >> 7
			st ^= st << 17
			tok[k] = hex[st&15]
		}
		s := fmt.Sprintf("%s/%s %s %s [%s-%d]", w0, w1, w2, w3, string(tok[:]), i%10000)
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
		rawBytes += 4 + len(s)
	}
	sort.Strings(out)
	return out
}

func encodeDenseDictBlockForTest(vals []string) ([]byte, uint64) {
	var totalStr uint64
	rawSize := 0
	for _, v := range vals {
		totalStr += uint64(len(v))
		rawSize += 4 + len(v)
	}
	enc := columnPartImageEncoder{buf: make([]byte, 0, rawSize)}
	for _, v := range vals {
		enc.str(v)
	}
	return enc.bytes(), totalStr
}

func TestW16CDictCompressionDiagnosticMatrix(t *testing.T) {
	if testing.Short() {
		t.Skip("diagnostic matrix skipped in -short mode")
	}
	datasets := []struct {
		name string
		vals []string
	}{
		{name: "url_1MiB", vals: makeW16CRealisticURLDict(1 << 20)},
		{name: "url_4MiB", vals: makeW16CRealisticURLDict(4 << 20)},
		{name: "url_10MiB", vals: makeW16CRealisticURLDict(10 << 20)},
		{name: "url_12MiB", vals: makeW16CRealisticURLDict(12 << 20)},
		{name: "title_4MiB", vals: makeW16CRealisticTitleDict(4 << 20)},
		{name: "title_10MiB", vals: makeW16CRealisticTitleDict(10 << 20)},
		{name: "search_4MiB", vals: makeW16CRealisticSearchPhraseDict(4 << 20)},
		{name: "search_10MiB", vals: makeW16CRealisticSearchPhraseDict(10 << 20)},
		{name: "w16_synth_url_100k", vals: makeW16SortedURLDictValues(100_000)},
		{name: "weburl_4MiB", vals: makeW16CHighEntropyWebURLDict(4 << 20)},
		{name: "weburl_10MiB", vals: makeW16CHighEntropyWebURLDict(10 << 20)},
		{name: "weburl_14MiB", vals: makeW16CHighEntropyWebURLDict(14 << 20)},
		{name: "nattitle_4MiB", vals: makeW16CNaturalTitleDict(4 << 20)},
		{name: "nattitle_10MiB", vals: makeW16CNaturalTitleDict(10 << 20)},
		{name: "nattitle_14MiB", vals: makeW16CNaturalTitleDict(14 << 20)},
		{name: "cyrtitle_4MiB", vals: makeW16CCyrillicTitleDict(4 << 20)},
		{name: "cyrtitle_10MiB", vals: makeW16CCyrillicTitleDict(10 << 20)},
		{name: "jsonparams_4MiB", vals: makeW16CJSONParamsDict(4 << 20)},
		{name: "jsonparams_10MiB", vals: makeW16CJSONParamsDict(10 << 20)},
		{name: "w16_test_urls_64", vals: append([]string{""}, makeW16SortedURLDictValues(63)...)},
		{name: "w16_test_utf8_48", vals: func() []string {
			v := make([]string, 48)
			for i := range v {
				v[i] = fmt.Sprintf("https://example.jp/カテゴリ/日本語パス/記事-%04d-🚀", i)
			}
			sort.Strings(v)
			return v
		}()},
		{name: "collections_v2_urls_32", vals: func() []string {
			v := make([]string, 32)
			for i := range v {
				v[i] = fmt.Sprintf("https://www.example-news.com/articles/2026/section-%02d/item-%04d?utm_source=feed&page=%02d&ref=home", i%4, i, i%10)
			}
			return v
		}()},
	}

	zstdDef, err := getAutoCodecZstdEncoder(false)
	if err != nil {
		t.Fatal(err)
	}
	defer putAutoCodecZstdEncoder(false, zstdDef)
	zstdDen, err := getAutoCodecZstdEncoder(true)
	if err != nil {
		t.Fatal(err)
	}
	defer putAutoCodecZstdEncoder(true, zstdDen)

	minlzLenOrNA := func(b []byte) int {
		if minlz.MaxEncodedLen(len(b)) < 0 {
			return -1
		}
		out, err := minlz.Encode(nil, b, minlz.LevelFastestSIMD)
		if err != nil {
			return -1
		}
		return len(out)
	}

	for _, ds := range datasets {
		denseRaw, totalStr := encodeDenseDictBlockForTest(ds.vals)
		frontRaw, ok := encodeFrontCodedDictionaryBlock(nil, ds.vals, totalStr, 0)
		if !ok {
			t.Fatalf("%s: encodeFrontCodedDictionaryBlock failed", ds.name)
		}

		dMinLZ := minlzLenOrNA(denseRaw)
		dZDef := len(zstdDef.EncodeAll(denseRaw, nil))
		dZDen := len(zstdDen.EncodeAll(denseRaw, nil))

		fMinLZ := minlzLenOrNA(frontRaw)
		fZDef := len(zstdDef.EncodeAll(frontRaw, nil))
		fZDen := len(zstdDen.EncodeAll(frontRaw, nil))

		dBalC, dBalOut, err := EncodeAutoBlock(nil, denseRaw, AutoCodecOptions{Profile: AutoCodecBalanced})
		if err != nil {
			t.Fatal(err)
		}
		fBalC, fBalOut, err := EncodeAutoBlock(nil, frontRaw, AutoCodecOptions{Profile: AutoCodecBalanced})
		if err != nil {
			t.Fatal(err)
		}
		dDenC, dDenOut, err := EncodeAutoBlock(nil, denseRaw, AutoCodecOptions{Profile: AutoCodecDensity})
		if err != nil {
			t.Fatal(err)
		}
		fDenC, fDenOut, err := EncodeAutoBlock(nil, frontRaw, AutoCodecOptions{Profile: AutoCodecDensity})
		if err != nil {
			t.Fatal(err)
		}
		dSpdC, dSpdOut, err := EncodeAutoBlock(nil, denseRaw, AutoCodecOptions{Profile: AutoCodecSpeed})
		if err != nil {
			t.Fatal(err)
		}
		fSpdC, fSpdOut, err := EncodeAutoBlock(nil, frontRaw, AutoCodecOptions{Profile: AutoCodecSpeed})
		if err != nil {
			t.Fatal(err)
		}

		t.Logf("%-18s entries=%6d denseRaw=%8d frontRaw=%8d (%.1f%%) | "+
			"D+MinLZ=%8d D+ZDef=%8d D+ZDen=%8d | F+MinLZ=%8d F+ZDef=%8d F+ZDen=%8d | "+
			"Bal: D=%s(%d) F=%s(%d) delta=%+d (%+.1f%%) | "+
			"Den: D=%s(%d) F=%s(%d) delta=%+d | Spd: D=%s(%d) F=%s(%d) delta=%+d",
			ds.name, len(ds.vals), len(denseRaw), len(frontRaw), float64(len(frontRaw))*100/float64(len(denseRaw)),
			dMinLZ, dZDef, dZDen, fMinLZ, fZDef, fZDen,
			dBalC, len(dBalOut), fBalC, len(fBalOut), len(fBalOut)-len(dBalOut), float64(len(fBalOut)-len(dBalOut))*100/float64(len(dBalOut)),
			dDenC, len(dDenOut), fDenC, len(fDenOut), len(fDenOut)-len(dDenOut),
			dSpdC, len(dSpdOut), fSpdC, len(fSpdOut), len(fSpdOut)-len(dSpdOut),
		)
	}
}

func BenchmarkW16CDictDecodeMatrix(b *testing.B) {
	datasets := []struct {
		name string
		vals []string
	}{
		{name: "url_4MiB", vals: makeW16CRealisticURLDict(4 << 20)},
		{name: "url_10MiB", vals: makeW16CRealisticURLDict(10 << 20)},
		{name: "weburl_10MiB", vals: makeW16CHighEntropyWebURLDict(10 << 20)},
		{name: "weburl_14MiB", vals: makeW16CHighEntropyWebURLDict(14 << 20)},
		{name: "nattitle_10MiB", vals: makeW16CNaturalTitleDict(10 << 20)},
		{name: "cyrtitle_10MiB", vals: makeW16CCyrillicTitleDict(10 << 20)},
		{name: "jsonparams_10MiB", vals: makeW16CJSONParamsDict(10 << 20)},
	}

	zstdDef, err := getAutoCodecZstdEncoder(false)
	if err != nil {
		b.Fatal(err)
	}
	defer putAutoCodecZstdEncoder(false, zstdDef)

	mode := DictionaryDecodeMode{FlatValuesByCode: true, SkipUTF8Validation: true}

	for _, ds := range datasets {
		denseRaw, totalStr := encodeDenseDictBlockForTest(ds.vals)
		frontRaw, ok := encodeFrontCodedDictionaryBlock(nil, ds.vals, totalStr, 0)
		if !ok {
			b.Fatalf("%s: encodeFrontCodedDictionaryBlock failed", ds.name)
		}
		numEntries := len(ds.vals)

		denseZSTD := zstdDef.EncodeAll(denseRaw, nil)
		frontZSTD := zstdDef.EncodeAll(frontRaw, nil)

		var denseMinLZ []byte
		if minlz.MaxEncodedLen(len(denseRaw)) >= 0 {
			denseMinLZ, _ = minlz.Encode(nil, denseRaw, minlz.LevelFastestSIMD)
		}
		var frontMinLZ []byte
		if minlz.MaxEncodedLen(len(frontRaw)) >= 0 {
			frontMinLZ, _ = minlz.Encode(nil, frontRaw, minlz.LevelFastestSIMD)
		}

		b.Run(ds.name, func(b *testing.B) {
			runDense := func(name string, codec Compression, payload []byte) {
				if len(payload) == 0 {
					return
				}
				b.Run(name, func(b *testing.B) {
					b.SetBytes(int64(totalStr))
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						decomp, _, err := decompressDictionaryColumnBlockInto("c", payload, codec, len(denseRaw), nil)
						if err != nil {
							b.Fatal(err)
						}
						out := DecodedDictionaries{FlatValuesByCode: make(map[string]FlatDictionary, 1)}
						if _, err := decodeIndexedDenseColumnBlockForModeOwned("c", decomp, numEntries, mode, true, &out); err != nil {
							b.Fatal(err)
						}
					}
					b.StopTimer()
					b.ReportMetric(float64(len(payload)), "stored_B")
					b.ReportMetric(float64(len(payload))*100.0/float64(totalStr), "ratio_%")
				})
			}
			runFront := func(name string, codec Compression, payload []byte) {
				if len(payload) == 0 {
					return
				}
				b.Run(name, func(b *testing.B) {
					b.SetBytes(int64(totalStr))
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						decomp, _, err := decompressDictionaryColumnBlockInto("c", payload, codec, len(frontRaw), nil)
						if err != nil {
							b.Fatal(err)
						}
						out := DecodedDictionaries{FlatValuesByCode: make(map[string]FlatDictionary, 1)}
						if err := decodeIndexedFrontCodedColumnBlockForMode("c", decomp, numEntries, mode, &out); err != nil {
							b.Fatal(err)
						}
					}
					b.StopTimer()
					b.ReportMetric(float64(len(payload)), "stored_B")
					b.ReportMetric(float64(len(payload))*100.0/float64(totalStr), "ratio_%")
				})
			}

			runDense("Dense_ZSTD", CompressionZSTD, denseZSTD)
			runDense("Dense_MinLZ", CompressionMinLZ, denseMinLZ)
			runFront("Front_ZSTD", CompressionZSTD, frontZSTD)
			runFront("Front_MinLZ", CompressionMinLZ, frontMinLZ)
		})
	}
}

func TestW16CFrontCodedCompressedGatingUnit(t *testing.T) {
	cases := []struct {
		name           string
		denseRawLen    int
		denseStoredLen int
		denseCodec     Compression
		frontStoredLen int
		frontCodec     Compression
		useAuto        bool
		autoOpts       AutoCodecOptions
		want           bool
	}{
		// Invalid / empty lengths always reject.
		{
			name: "zero_dense_len", denseRawLen: 1000, denseStoredLen: 0, denseCodec: CompressionZSTD,
			frontStoredLen: 500, frontCodec: CompressionZSTD, useAuto: true, autoOpts: AutoCodecOptions{Profile: AutoCodecBalanced}, want: false,
		},
		{
			name: "zero_front_len", denseRawLen: 1000, denseStoredLen: 500, denseCodec: CompressionZSTD,
			frontStoredLen: 0, frontCodec: CompressionZSTD, useAuto: true, autoOpts: AutoCodecOptions{Profile: AutoCodecBalanced}, want: false,
		},
		// Explicit compression (!useAuto): require >= 5% compressed savings.
		{
			name: "explicit_minlz_regresses", denseRawLen: 4 << 20, denseStoredLen: 1774955, denseCodec: CompressionMinLZ,
			frontStoredLen: 1794503, frontCodec: CompressionMinLZ, useAuto: false, want: false,
		},
		{
			name: "explicit_minlz_marginal_3pct", denseRawLen: 4 << 20, denseStoredLen: 1000, denseCodec: CompressionMinLZ,
			frontStoredLen: 970, frontCodec: CompressionMinLZ, useAuto: false, want: false,
		},
		{
			name: "explicit_minlz_wins_5_3pct", denseRawLen: 3200, denseStoredLen: 380, denseCodec: CompressionMinLZ,
			frontStoredLen: 360, frontCodec: CompressionMinLZ, useAuto: false, want: true,
		},
		// AutoCodecBalanced: MinLZ cliff (>8 MiB -> <=8 MiB) must NEVER regress disk size vs Dense+ZSTD.
		{
			name: "balanced_cliff_front_minlz_larger_than_dense_zstd", denseRawLen: 10 << 20, denseStoredLen: 3809070, denseCodec: CompressionZSTD,
			frontStoredLen: 4360671, frontCodec: CompressionMinLZ, useAuto: true, autoOpts: AutoCodecOptions{Profile: AutoCodecBalanced}, want: false,
		},
		{
			name: "balanced_cliff_front_minlz_equal_to_dense_zstd", denseRawLen: 10 << 20, denseStoredLen: 3662822, denseCodec: CompressionZSTD,
			frontStoredLen: 3662822, frontCodec: CompressionMinLZ, useAuto: true, autoOpts: AutoCodecOptions{Profile: AutoCodecBalanced}, want: true,
		},
		{
			name: "balanced_cliff_front_minlz_strictly_smaller_and_faster", denseRawLen: 10 << 20, denseStoredLen: 3662822, denseCodec: CompressionZSTD,
			frontStoredLen: 3634852, frontCodec: CompressionMinLZ, useAuto: true, autoOpts: AutoCodecOptions{Profile: AutoCodecBalanced}, want: true,
		},
		{
			name: "balanced_cliff_front_minlz_wins_13pct", denseRawLen: 10 << 20, denseStoredLen: 2240040, denseCodec: CompressionZSTD,
			frontStoredLen: 1950410, frontCodec: CompressionMinLZ, useAuto: true, autoOpts: AutoCodecOptions{Profile: AutoCodecBalanced}, want: true,
		},
		// AutoCodecBalanced: same-tier Front+ZSTD vs Dense+ZSTD trades savings against unpack CPU.
		{
			name: "balanced_zstd_marginal_3pct_stays_dense", denseRawLen: 10 << 20, denseStoredLen: 3809070, denseCodec: CompressionZSTD,
			frontStoredLen: 3693236, frontCodec: CompressionZSTD, useAuto: true, autoOpts: AutoCodecOptions{Profile: AutoCodecBalanced}, want: false,
		},
		{
			name: "balanced_zstd_7_8pct_uses_front", denseRawLen: 14 << 20, denseStoredLen: 5093809, denseCodec: CompressionZSTD,
			frontStoredLen: 4695525, frontCodec: CompressionZSTD, useAuto: true, autoOpts: AutoCodecOptions{Profile: AutoCodecBalanced}, want: true,
		},
		{
			name: "balanced_zstd_strong_18pct_uses_front", denseRawLen: 10 << 20, denseStoredLen: 2240040, denseCodec: CompressionZSTD,
			frontStoredLen: 1828586, frontCodec: CompressionZSTD, useAuto: true, autoOpts: AutoCodecOptions{Profile: AutoCodecBalanced}, want: true,
		},
		// AutoCodecBalanced: Front+ZSTD vs Dense+MinLZ on large dicts (>= 256 KiB)
		// requires the balanced large-dictionary ZSTD bar (>= 30%).
		{
			name: "balanced_front_zstd_vs_dense_minlz_13pct_rejected", denseRawLen: 4 << 20, denseStoredLen: 1000000, denseCodec: CompressionMinLZ,
			frontStoredLen: 870000, frontCodec: CompressionZSTD, useAuto: true, autoOpts: AutoCodecOptions{Profile: AutoCodecBalanced}, want: false,
		},
		{
			name: "balanced_front_zstd_vs_dense_minlz_15pct_rejected", denseRawLen: 4 << 20, denseStoredLen: 1000000, denseCodec: CompressionMinLZ,
			frontStoredLen: 849000, frontCodec: CompressionZSTD, useAuto: true, autoOpts: AutoCodecOptions{Profile: AutoCodecBalanced}, want: false,
		},
		{
			name: "balanced_front_zstd_vs_dense_minlz_24pct_rejected", denseRawLen: 4 << 20, denseStoredLen: 1000000, denseCodec: CompressionMinLZ,
			frontStoredLen: 760000, frontCodec: CompressionZSTD, useAuto: true, autoOpts: AutoCodecOptions{Profile: AutoCodecBalanced}, want: false,
		},
		{
			name: "balanced_front_zstd_vs_dense_minlz_30pct_accepted", denseRawLen: 4 << 20, denseStoredLen: 1000000, denseCodec: CompressionMinLZ,
			frontStoredLen: 699000, frontCodec: CompressionZSTD, useAuto: true, autoOpts: AutoCodecOptions{Profile: AutoCodecBalanced}, want: true,
		},
		{
			name: "balanced_small_dict_front_zstd_vs_dense_minlz_37_5pct_accepted", denseRawLen: 64 << 10, denseStoredLen: 40000, denseCodec: CompressionMinLZ,
			frontStoredLen: 25000, frontCodec: CompressionZSTD, useAuto: true, autoOpts: AutoCodecOptions{Profile: AutoCodecBalanced}, want: true,
		},
		{
			name: "balanced_large_dict_explicit_override_15pct_accepted", denseRawLen: 4 << 20, denseStoredLen: 1000000, denseCodec: CompressionMinLZ,
			frontStoredLen: 849000, frontCodec: CompressionZSTD, useAuto: true, autoOpts: AutoCodecOptions{Profile: AutoCodecBalanced, ZSTDExtraSavingsRatio: 0.15}, want: true,
		},
		// AutoCodecDensity: continuous utility under GoalStorageDense favors
		// smaller stored size without an arbitrary 3% cliff.
		{
			name: "density_2pct_accepted", denseRawLen: 10 << 20, denseStoredLen: 1000000, denseCodec: CompressionZSTD,
			frontStoredLen: 980000, frontCodec: CompressionZSTD, useAuto: true, autoOpts: AutoCodecOptions{Profile: AutoCodecDensity}, want: true,
		},
		{
			name: "density_4pct_accepted", denseRawLen: 10 << 20, denseStoredLen: 3665657, denseCodec: CompressionZSTD,
			frontStoredLen: 3530844, frontCodec: CompressionZSTD, useAuto: true, autoOpts: AutoCodecOptions{Profile: AutoCodecDensity}, want: true,
		},
		// AutoCodecSpeed: GoalWriteSpeed excludes slow ZSTD under MinEncodeMBps=200,
		// so eligible Front+MinLZ wins without a hardcoded SkipZSTDWhenMinLZRatioLE cliff.
		{
			name: "speed_front_minlz_over_dense_zstd_20pct_gap_accepted", denseRawLen: 10 << 20, denseStoredLen: 2809366, denseCodec: CompressionZSTD,
			frontStoredLen: 3388430, frontCodec: CompressionMinLZ, useAuto: true, autoOpts: AutoCodecOptions{Profile: AutoCodecSpeed}, want: true,
		},
		{
			name: "speed_front_minlz_over_dense_zstd_50pct_larger_accepted", denseRawLen: 10 << 20, denseStoredLen: 2000000, denseCodec: CompressionZSTD,
			frontStoredLen: 3000000, frontCodec: CompressionMinLZ, useAuto: true, autoOpts: AutoCodecOptions{Profile: AutoCodecSpeed}, want: true,
		},
		{
			name: "speed_front_minlz_regresses_vs_dense_minlz", denseRawLen: 4 << 20, denseStoredLen: 1774955, denseCodec: CompressionMinLZ,
			frontStoredLen: 1794503, frontCodec: CompressionMinLZ, useAuto: true, autoOpts: AutoCodecOptions{Profile: AutoCodecSpeed}, want: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := shouldUseFrontCodedDictionaryBlock(
				tc.denseRawLen, tc.denseStoredLen, tc.denseCodec,
				tc.frontStoredLen, tc.frontCodec, tc.useAuto, tc.autoOpts,
			)
			if got != tc.want {
				t.Fatalf("shouldUseFrontCodedDictionaryBlock() = %v, want %v", got, tc.want)
			}
		})
	}
}

func buildW16CDictTestPart(t testing.TB, cols map[string][]string) (*ColumnPart, map[string]map[string]int64) {
	t.Helper()
	names := make([]string, 0, len(cols))
	for name := range cols {
		names = append(names, name)
	}
	sort.Strings(names)
	colDefs := make([]ColumnDefinition, 0, len(names)+1)
	colDefs = append(colDefs, ColumnDefinition{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64})
	const rows = 32
	batchCols := map[string][]int64{"id": make([]int64, rows)}
	for r := 0; r < rows; r++ {
		batchCols["id"][r] = int64(r + 1)
	}
	dicts := make(map[string]map[string]int64, len(names))
	for _, name := range names {
		vals := cols[name]
		colDefs = append(colDefs, ColumnDefinition{
			Name:        name,
			Type:        ColumnTypeLowCardinalityCode,
			Cardinality: uint32(len(vals)),
		})
		codes := make([]int64, rows)
		for r := 0; r < rows; r++ {
			codes[r] = int64(r % len(vals))
		}
		batchCols[name] = codes
		m := make(map[string]int64, len(vals))
		for i, v := range vals {
			m[v] = int64(i)
		}
		dicts[name] = m
	}
	opts := Options{
		SchemaVersion:     1,
		SchemaMode:        ColumnSchemaFixed,
		Columns:           colDefs,
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: rows, DefaultCodecBlockRows: rows},
	}
	part, err := BuildColumnPart(1603, opts, Batch{Rows: rows, Columns: batchCols})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	return part, dicts
}

func TestW16CEndToEndBalancedDictGatingAndParity(t *testing.T) {
	if testing.Short() {
		t.Skip("end-to-end large dictionary gating test skipped in -short mode")
	}
	colVals := map[string][]string{
		"url_10m":        makeW16CRealisticURLDict(10 << 20),
		"weburl_10m":     makeW16CHighEntropyWebURLDict(10 << 20),
		"nattitle_4m":    makeW16CNaturalTitleDict(4 << 20),
		"cyrtitle_4m":    makeW16CCyrillicTitleDict(4 << 20),
		"nattitle_10m":   makeW16CNaturalTitleDict(10 << 20),
		"cliff_10m":      makeW16CMinLZCliffDict(10 << 20),
		"cyrtitle_10m":   makeW16CCyrillicTitleDict(10 << 20),
		"jsonparams_10m": makeW16CJSONParamsDict(10 << 20),
	}
	part, dicts := buildW16CDictTestPart(t, colVals)

	// Measure baseline Dense compressed sizes and blind-Front (Stage R) sizes under AutoCodecBalanced.
	denseBalLen := make(map[string]int, len(colVals))
	frontBalLen := make(map[string]int, len(colVals))
	frontBalCodec := make(map[string]Compression, len(colVals))
	for name, vals := range colVals {
		denseRaw, totalStr := encodeDenseDictBlockForTest(vals)
		_, out, err := encodeAutoBlockWithClass(nil, denseRaw, AutoCodecOptions{Profile: AutoCodecBalanced}, compresspolicy.ColumnarBlockDictionary, nil)
		if err != nil {
			t.Fatalf("dense balanced %s: %v", name, err)
		}
		denseBalLen[name] = len(out)
		frontRaw, ok := encodeFrontCodedDictionaryBlock(nil, vals, totalStr, 0)
		if !ok {
			t.Fatalf("front-code %s failed", name)
		}
		fc, fout, err := encodeAutoBlockWithClass(nil, frontRaw, AutoCodecOptions{Profile: AutoCodecBalanced}, compresspolicy.ColumnarBlockDictionary, nil)
		if err != nil {
			t.Fatalf("front balanced %s: %v", name, err)
		}
		frontBalLen[name] = len(fout)
		frontBalCodec[name] = fc
	}
	// Under SectionRoleFullDictionary -> BalanceReadHeavyFullSection (8.0 >= 4.5),
	// dense >8 MiB cliff_10m compresses with ZSTD (~4.6 MiB) while front-coded
	// cliff_10m (7.85 MiB <= 8 MiB) compresses with MinLZ (~5.0 MiB), exercising
	// the MinLZ cliff guard so BuildColumnPartImage must keep Dense+ZSTD rather
	// than regressing size to Front+MinLZ.
	if frontBalCodec["cliff_10m"] != CompressionMinLZ || frontBalLen["cliff_10m"] <= denseBalLen["cliff_10m"] {
		t.Fatalf("cliff_10m expected front-coded MinLZ > dense ZSTD under BalanceReadHeavyFullSection: front=(%s,%d) dense=%d",
			frontBalCodec["cliff_10m"], frontBalLen["cliff_10m"], denseBalLen["cliff_10m"])
	}

	// 1. AutoCodecBalanced: must NEVER exceed dense compressed size, must keep
	// cliff_10m Dense+ZSTD (avoiding MinLZ cliff regression), must compress
	// >8 MiB jsonparams_10m with ZSTD instead of raw fallback, and must select
	// FrontCoded+MinLZ on prefix-heavy url_10m/weburl_10m.
	balOpts := ColumnPartImageOptions{
		Dictionaries:              dicts,
		SectionAutoCodec:          true,
		SectionAutoCodecOptions:   AutoCodecOptions{Profile: AutoCodecBalanced},
		PerColumnDictionaryBlocks: true,
	}
	balImg, err := BuildColumnPartImage(part, balOpts)
	if err != nil {
		t.Fatalf("BuildColumnPartImage(balanced): %v", err)
	}
	// Determinism: PrepareColumnPartImage + Finalize must match byte-for-byte.
	prepared, err := PrepareColumnPartImage(part, balOpts)
	if err != nil {
		t.Fatalf("PrepareColumnPartImage(balanced): %v", err)
	}
	finalImg, err := prepared.Finalize(part.Descriptor.PartID)
	if err != nil {
		t.Fatalf("Finalize(balanced): %v", err)
	}
	if !bytes.Equal(balImg.Bytes, finalImg.Bytes) {
		t.Fatalf("PrepareColumnPartImage+Finalize bytes differ from BuildColumnPartImage")
	}

	parsedBal, err := ParseColumnPartImage(balImg.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage(balanced): %v", err)
	}
	tableBal := i4PerColDictParseTable(t, parsedBal)
	byNameBal := make(map[string]indexedDictionaryColumnEntry, len(tableBal))
	for _, e := range tableBal {
		byNameBal[e.name] = e
		if e.compressedLen > denseBalLen[e.name] {
			t.Fatalf("balanced %s compressed regression: got %d > dense %d", e.name, e.compressedLen, denseBalLen[e.name])
		}
		t.Logf("balanced %-14s flags=0x%x codec=%-5s compLen=%8d denseBal=%8d delta=%+d",
			e.name, e.flags, e.codec, e.compressedLen, denseBalLen[e.name], e.compressedLen-denseBalLen[e.name])
	}
	if byNameBal["url_10m"].flags != dictionaryIndexedFlagFrontCoded || byNameBal["url_10m"].codec != CompressionMinLZ {
		t.Fatalf("url_10m got flags=0x%x codec=%s want front-coded+minlz", byNameBal["url_10m"].flags, byNameBal["url_10m"].codec)
	}
	if byNameBal["weburl_10m"].flags != dictionaryIndexedFlagFrontCoded || byNameBal["weburl_10m"].codec != CompressionMinLZ {
		t.Fatalf("weburl_10m got flags=0x%x codec=%s want front-coded+minlz (strictly smaller and 1.9x faster decode)", byNameBal["weburl_10m"].flags, byNameBal["weburl_10m"].codec)
	}
	if byNameBal["cliff_10m"].flags != dictionaryIndexedFlagDense || byNameBal["cliff_10m"].codec != CompressionZSTD {
		t.Fatalf("cliff_10m got flags=0x%x codec=%s want dense+zstd (must avoid MinLZ cliff regression)", byNameBal["cliff_10m"].flags, byNameBal["cliff_10m"].codec)
	}
	for _, wantZSTD := range []string{"nattitle_4m", "cyrtitle_4m", "nattitle_10m", "cyrtitle_10m", "jsonparams_10m"} {
		if byNameBal[wantZSTD].codec != CompressionZSTD {
			t.Fatalf("balanced %s got flags=0x%x codec=%s want zstd under BalanceReadHeavyFullSection",
				wantZSTD, byNameBal[wantZSTD].flags, byNameBal[wantZSTD].codec)
		}
	}

	// Verify 100% round-trip parity via DictionariesForModes.
	modes := make(map[string]DictionaryDecodeMode, len(colVals))
	for name := range colVals {
		modes[name] = DictionaryDecodeMode{FlatValuesByCode: true, SkipUTF8Validation: true}
	}
	decodedBal, err := parsedBal.DictionariesForModes(modes)
	if err != nil {
		t.Fatalf("DictionariesForModes(balanced): %v", err)
	}
	for name, wantVals := range colVals {
		fd := decodedBal.FlatValuesByCode[name]
		if fd.Len() != len(wantVals) {
			t.Fatalf("balanced decoded %s len=%d want %d", name, fd.Len(), len(wantVals))
		}
		for _, idx := range []int{0, 1, len(wantVals) / 2, len(wantVals) - 1} {
			got := string(fd.Arena[fd.Offsets[idx]:fd.Offsets[idx+1]])
			if got != wantVals[idx] {
				t.Fatalf("balanced decoded %s[%d]=%q want %q", name, idx, got, wantVals[idx])
			}
		}
	}

	// 2. AutoCodecDensity: retains front-coding wherever compressed savings >= 3%
	// and never regresses compressed size vs dense density.
	denImg, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:              dicts,
		SectionAutoCodec:          true,
		SectionAutoCodecOptions:   AutoCodecOptions{Profile: AutoCodecDensity},
		PerColumnDictionaryBlocks: true,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage(density): %v", err)
	}
	parsedDen, err := ParseColumnPartImage(denImg.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage(density): %v", err)
	}
	byNameDen := make(map[string]indexedDictionaryColumnEntry)
	for _, e := range i4PerColDictParseTable(t, parsedDen) {
		byNameDen[e.name] = e
		if e.codec != CompressionZSTD {
			t.Fatalf("density %s got codec=%s want zstd", e.name, e.codec)
		}
	}
	for _, wantFrontDen := range []string{"url_10m", "weburl_10m", "nattitle_4m", "cyrtitle_4m", "nattitle_10m", "cyrtitle_10m", "jsonparams_10m"} {
		if byNameDen[wantFrontDen].flags != dictionaryIndexedFlagFrontCoded {
			t.Fatalf("density %s got flags=0x%x want front-coded", wantFrontDen, byNameDen[wantFrontDen].flags)
		}
	}

	// 3. Explicit CompressionMinLZ on nattitle_4m must reject front-coding (F+MinLZ > D+MinLZ).
	minlzImg, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:              map[string]map[string]int64{"nattitle_4m": dicts["nattitle_4m"]},
		SectionCompression:        CompressionMinLZ,
		PerColumnDictionaryBlocks: true,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage(minlz): %v", err)
	}
	parsedMinLZ, err := ParseColumnPartImage(minlzImg.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage(minlz): %v", err)
	}
	minlzTable := i4PerColDictParseTable(t, parsedMinLZ)
	if len(minlzTable) != 1 || minlzTable[0].flags != dictionaryIndexedFlagDense {
		t.Fatalf("explicit MinLZ on nattitle_4m got flags=0x%x want dense (F+MinLZ > D+MinLZ)", minlzTable[0].flags)
	}
}

// BenchmarkW16CBalancedDictSelectionAB compares Stage R (blind front-coding
// whenever raw < 7/8 dense) vs Wave 16C-3 (compressed-size-gated selection) on
// a mixed realistic multi-column dictionary workload (URL + WebURL + Natural
// Title + Cyrillic Title + JSON Params at 10 MiB each = 50 MiB raw dense).
func BenchmarkW16CBalancedDictSelectionAB(b *testing.B) {
	colVals := map[string][]string{
		"url_10m":        makeW16CRealisticURLDict(10 << 20),
		"weburl_10m":     makeW16CHighEntropyWebURLDict(10 << 20),
		"cliff_10m":      makeW16CMinLZCliffDict(10 << 20),
		"nattitle_10m":   makeW16CNaturalTitleDict(10 << 20),
		"cyrtitle_10m":   makeW16CCyrillicTitleDict(10 << 20),
		"jsonparams_10m": makeW16CJSONParamsDict(10 << 20),
	}
	colNames := []string{"cliff_10m", "cyrtitle_10m", "jsonparams_10m", "nattitle_10m", "url_10m", "weburl_10m"}
	type preparedCol struct {
		name      string
		entries   int
		totalStr  uint64
		denseRaw  []byte
		frontRaw  []byte
		denseBalC Compression
		denseBal  []byte
		frontBalC Compression
		frontBal  []byte
	}
	cols := make([]preparedCol, 0, len(colNames))
	var totalStrAll uint64
	var stageP2Stored, stageRStored, w16c3Stored int
	for _, name := range colNames {
		vals := colVals[name]
		denseRaw, totalStr := encodeDenseDictBlockForTest(vals)
		frontRaw, ok := encodeFrontCodedDictionaryBlock(nil, vals, totalStr, 0)
		if !ok {
			b.Fatalf("front-code %s failed", name)
		}
		dC, dOut, err := EncodeAutoBlock(nil, denseRaw, AutoCodecOptions{Profile: AutoCodecBalanced})
		if err != nil {
			b.Fatal(err)
		}
		fC, fOut, err := EncodeAutoBlock(nil, frontRaw, AutoCodecOptions{Profile: AutoCodecBalanced})
		if err != nil {
			b.Fatal(err)
		}
		totalStrAll += totalStr
		stageP2Stored += len(dOut)
		stageRStored += len(fOut)
		if shouldUseFrontCodedDictionaryBlock(len(denseRaw), len(dOut), dC, len(fOut), fC, true, AutoCodecOptions{Profile: AutoCodecBalanced}) {
			w16c3Stored += len(fOut)
		} else {
			w16c3Stored += len(dOut)
		}
		cols = append(cols, preparedCol{
			name: name, entries: len(vals), totalStr: totalStr,
			denseRaw: denseRaw, frontRaw: frontRaw,
			denseBalC: dC, denseBal: dOut, frontBalC: fC, frontBal: fOut,
		})
	}

	mode := DictionaryDecodeMode{FlatValuesByCode: true, SkipUTF8Validation: true}
	runDecode := func(b *testing.B, policy string, storedTotal int) {
		b.SetBytes(int64(totalStrAll))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out := DecodedDictionaries{FlatValuesByCode: make(map[string]FlatDictionary, len(cols))}
			for _, c := range cols {
				useFront := false
				switch policy {
				case "stage_p2_dense":
					useFront = false
				case "stage_r_blind_front":
					useFront = true
				case "w16c3_gated":
					useFront = shouldUseFrontCodedDictionaryBlock(
						len(c.denseRaw), len(c.denseBal), c.denseBalC,
						len(c.frontBal), c.frontBalC, true, AutoCodecOptions{Profile: AutoCodecBalanced},
					)
				}
				if useFront {
					decomp, _, err := decompressDictionaryColumnBlockInto(c.name, c.frontBal, c.frontBalC, len(c.frontRaw), nil)
					if err != nil {
						b.Fatal(err)
					}
					if err := decodeIndexedFrontCodedColumnBlockForMode(c.name, decomp, c.entries, mode, &out); err != nil {
						b.Fatal(err)
					}
				} else {
					decomp, _, err := decompressDictionaryColumnBlockInto(c.name, c.denseBal, c.denseBalC, len(c.denseRaw), nil)
					if err != nil {
						b.Fatal(err)
					}
					if _, err := decodeIndexedDenseColumnBlockForModeOwned(c.name, decomp, c.entries, mode, true, &out); err != nil {
						b.Fatal(err)
					}
				}
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(storedTotal), "stored_B")
		b.ReportMetric(float64(storedTotal)*100.0/float64(totalStrAll), "ratio_%")
	}

	b.Run("StageP2_DenseOnly", func(b *testing.B) { runDecode(b, "stage_p2_dense", stageP2Stored) })
	b.Run("StageR_BlindFront", func(b *testing.B) { runDecode(b, "stage_r_blind_front", stageRStored) })
	b.Run("W16C3_Gated", func(b *testing.B) { runDecode(b, "w16c3_gated", w16c3Stored) })
}

// BenchmarkW18BBalancedLargeDictPolicyAB measures paired before (0.15 large-block
// bar) vs after (0.30 large-dictionary bar) decode latency and total stored
// bytes on realistic front-coded large string dictionaries (512 KiB - 4 MiB),
// small dictionaries (< 256 KiB), and regular integer/text granules under
// AutoCodecBalanced.
func BenchmarkW18BBalancedLargeDictPolicyAB(b *testing.B) {
	largeDictCols := map[string][]string{
		"referer_512k": makeW18BStructuredURIDictEntries(3_000),
		"nattitle_4m":  makeW16CNaturalTitleDict(4 << 20),
		"cyrtitle_4m":  makeW16CCyrillicTitleDict(4 << 20),
		"url_2m":       makeW16CRealisticURLDict(2 << 20),
	}
	smallDictVals := makeW18BStructuredURIDictEntries(360)

	allDicts := make(map[string][]string, len(largeDictCols)+1)
	for k, v := range largeDictCols {
		allDicts[k] = v
	}
	allDicts["small_uri_64k"] = smallDictVals

	part, dicts := buildW16CDictTestPart(b, allDicts)

	var logicalLargeStrBytes, logicalAllStrBytes int64
	for name, vals := range allDicts {
		var colBytes int64
		for _, v := range vals {
			colBytes += int64(len(v))
		}
		logicalAllStrBytes += colBytes
		if _, isLarge := largeDictCols[name]; isLarge {
			logicalLargeStrBytes += colBytes
		}
	}

	// Also include representative 64 KiB text/log and integer granules to verify
	// regular granules stay completely unchanged while large dicts accelerate.
	logGranuleRaw := makeAutoCodecLogBodyBlock(64 << 10)
	int64Vals := make([]int64, 8192)
	for i := range int64Vals {
		int64Vals[i] = int64(1_700_000_000 + i*13 + (i%17)*7)
	}
	intGranuleRaw, err := encodeInt64Payload(nil, int64Vals, EncodingDeltaVarint)
	if err != nil {
		b.Fatalf("encodeInt64Payload: %v", err)
	}

	buildVariant := func(name string, dictAutoOpts AutoCodecOptions) (parsed ColumnPartImage, largeDictStoredBytes int, allDictStoredBytes int, byCol map[string]indexedDictionaryColumnEntry, logCodec Compression, logEnc []byte, intCodec Compression, intEnc []byte) {
		img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
			Dictionaries:              dicts,
			SectionAutoCodec:          true,
			SectionAutoCodecOptions:   dictAutoOpts,
			PerColumnDictionaryBlocks: true,
		})
		if err != nil {
			b.Fatalf("BuildColumnPartImage(%s): %v", name, err)
		}
		parsed, err = ParseColumnPartImage(img.Bytes)
		if err != nil {
			b.Fatalf("ParseColumnPartImage(%s): %v", name, err)
		}
		table := i4PerColDictParseTable(b, parsed)
		byCol = make(map[string]indexedDictionaryColumnEntry, len(table))
		for _, e := range table {
			byCol[e.name] = e
			allDictStoredBytes += e.compressedLen
			if _, isLarge := largeDictCols[e.name]; isLarge {
				largeDictStoredBytes += e.compressedLen
			}
		}
		// Granules always use regular AutoCodecBalanced (0.12).
		logCodec, logEnc, err = EncodeAutoBlock(nil, logGranuleRaw, AutoCodecOptions{Profile: AutoCodecBalanced})
		if err != nil {
			b.Fatalf("EncodeAutoBlock(log): %v", err)
		}
		intCodec, intEnc, err = EncodeAutoBlock(nil, intGranuleRaw, AutoCodecOptions{Profile: AutoCodecBalanced})
		if err != nil {
			b.Fatalf("EncodeAutoBlock(int): %v", err)
		}
		return
	}

	beforeOpts := AutoCodecOptions{
		Profile:               AutoCodecBalanced,
		ZSTDExtraSavingsRatio: DefaultAutoCodecBalancedLargeBlockZSTDExtraSavingsRatio, // legacy 0.15
	}
	afterOpts := AutoCodecOptions{
		Profile: AutoCodecBalanced, // W18-B 0.30 for large dicts, 0.12 for small dicts
	}

	beforeImg, beforeLargeStored, beforeAllDictStored, beforeByCol, beforeLogC, beforeLogEnc, beforeIntC, beforeIntEnc := buildVariant("before_015", beforeOpts)
	afterImg, afterLargeStored, afterAllDictStored, afterByCol, afterLogC, afterLogEnc, afterIntC, afterIntEnc := buildVariant("after_030", afterOpts)

	if beforeByCol["small_uri_64k"].codec != CompressionZSTD || afterByCol["small_uri_64k"].codec != CompressionZSTD {
		b.Fatalf("small_uri_64k must stay ZSTD in both variants: before=%s after=%s",
			beforeByCol["small_uri_64k"].codec, afterByCol["small_uri_64k"].codec)
	}

	largeModes := make(map[string]DictionaryDecodeMode, len(largeDictCols))
	for name := range largeDictCols {
		largeModes[name] = DictionaryDecodeMode{FlatValuesByCode: true, SkipUTF8Validation: true}
	}
	allModes := make(map[string]DictionaryDecodeMode, len(allDicts))
	for name := range allDicts {
		allModes[name] = DictionaryDecodeMode{FlatValuesByCode: true, SkipUTF8Validation: true}
	}

	runLargeDicts := func(b *testing.B, parsed ColumnPartImage, storedBytes int) {
		b.SetBytes(logicalLargeStrBytes)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := parsed.DictionariesForModes(largeModes); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(storedBytes), "stored_B")
		b.ReportMetric(float64(storedBytes)*100.0/float64(logicalLargeStrBytes), "ratio_%")
	}

	runSingleDict := func(b *testing.B, parsed ColumnPartImage, col string, colMeta indexedDictionaryColumnEntry) {
		var colLogical int64
		for _, v := range allDicts[col] {
			colLogical += int64(len(v))
		}
		modes := map[string]DictionaryDecodeMode{
			col: {FlatValuesByCode: true, SkipUTF8Validation: true},
		}
		b.SetBytes(colLogical)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := parsed.DictionariesForModes(modes); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(colMeta.compressedLen), "stored_B")
		b.ReportMetric(float64(colMeta.compressedLen)*100.0/float64(colLogical), "ratio_%")
	}

	runMixed := func(b *testing.B, parsed ColumnPartImage, dictStored int, logC Compression, logEnc []byte, intC Compression, intEnc []byte) {
		totalRaw := logicalAllStrBytes + int64(len(logGranuleRaw)+len(intGranuleRaw))
		totalStored := dictStored + len(logEnc) + len(intEnc)
		logDst := make([]byte, 0, len(logGranuleRaw)+zstdDecodeFastSlack)
		intDst := make([]byte, 0, len(intGranuleRaw)+zstdDecodeFastSlack)
		b.SetBytes(totalRaw)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := parsed.DictionariesForModes(allModes); err != nil {
				b.Fatal(err)
			}
			if _, err := DecodeAutoBlock(logDst[:0], logC, len(logGranuleRaw), logEnc, 0); err != nil {
				b.Fatal(err)
			}
			if _, err := DecodeAutoBlock(intDst[:0], intC, len(intGranuleRaw), intEnc, 0); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(totalStored), "stored_B")
		b.ReportMetric(float64(totalStored)*100.0/float64(totalRaw), "ratio_%")
	}

	b.Run("Before_015_LargeDictsOnly", func(b *testing.B) {
		runLargeDicts(b, beforeImg, beforeLargeStored)
	})
	b.Run("After_030_LargeDictsOnly", func(b *testing.B) {
		runLargeDicts(b, afterImg, afterLargeStored)
	})
	for _, col := range []string{"referer_512k", "nattitle_4m", "cyrtitle_4m", "url_2m", "small_uri_64k"} {
		b.Run("Before_015_"+col+"_"+beforeByCol[col].codec.String(), func(b *testing.B) {
			runSingleDict(b, beforeImg, col, beforeByCol[col])
		})
		b.Run("After_030_"+col+"_"+afterByCol[col].codec.String(), func(b *testing.B) {
			runSingleDict(b, afterImg, col, afterByCol[col])
		})
	}
	b.Run("Before_015_MixedPartWithGranules", func(b *testing.B) {
		runMixed(b, beforeImg, beforeAllDictStored, beforeLogC, beforeLogEnc, beforeIntC, beforeIntEnc)
	})
	b.Run("After_030_MixedPartWithGranules", func(b *testing.B) {
		runMixed(b, afterImg, afterAllDictStored, afterLogC, afterLogEnc, afterIntC, afterIntEnc)
	})
}
