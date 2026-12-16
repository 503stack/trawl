package queue

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/textproto"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/503stack/trawl/internal/fetch"
	"github.com/503stack/trawl/internal/hls"
	"github.com/503stack/trawl/internal/httpdl"
	"github.com/503stack/trawl/internal/media"
	"github.com/503stack/trawl/internal/naming"
	"github.com/503stack/trawl/internal/notify"
	"github.com/503stack/trawl/internal/page"
)

var errDuplicate = errors.New("duplicate")

// download is what the transfer step produced.
type download struct {
	path     string
	isHLS    bool
	names    []string // filename candidates: Content-Disposition, URL path
	ctype    string
	final    *url.URL // plain files: URL after redirects
	expected media.Expect
}

// pipeline: download → transfer checks → remux → media checks → hash →
// name/extension → dedupe → atomic move.
func (m *Manager) pipeline(ctx context.Context, j *Job, r *run) error {
	req := j.Request
	work := filepath.Join(m.cfg.TempDir, j.ID)
	os.RemoveAll(work)
	if err := os.MkdirAll(work, 0o755); err != nil {
		return err
	}
	defer os.RemoveAll(work)

	hdr := buildHeader(req)
	var title string
	var pg *webPage
	if req.PageURL != "" && (req.Name == "" || req.URL == "") {
		p, err := m.fetchPage(ctx, req.PageURL, hdr)
		if err != nil {
			m.note(j, "could not read page: %v", err)
		} else {
			pg = p
			title = page.Title(p.data)
		}
	}

	var (
		dl  *download
		err error
	)
	if req.URL == "" {
		cands, err := m.pick(ctx, j, req.Playing, req.Candidates, req.Frames, pg, hdr)
		if err != nil {
			return err
		}
		if dl, err = m.transferFirst(ctx, j, r, work, req, hdr, cands); err != nil {
			return err
		}
	} else if dl, err = m.transfer(ctx, j, r, work, hdr, req.URL); err != nil {
		return err
	}
	// The link was a web page rather than a file: look for the video in it.
	if dl.ctype == "text/html" && req.URL != "" && !looksLikeMedia(req.URL) {
		if p, err := readPage(dl); err == nil {
			if title == "" {
				title = page.Title(p.data)
			}
			if cands, err := m.pick(ctx, j, nil, nil, nil, p, hdr); err == nil {
				os.Remove(dl.path)
				r.bytes.Store(0)
				r.total.Store(0)
				h := hdr
				if req.PageURL == "" {
					h = withReferer(req, hdr, req.URL)
				}
				if dl, err = m.transferFirst(ctx, j, r, work, req, h, cands); err != nil {
					return err
				}
			}
		}
	}

	m.update(j, func(j *Job) { j.State = Verifying })
	cands := []string{req.Name, title}
	for _, n := range dl.names {
		b, _ := naming.SplitExt(n)
		cands = append(cands, b)
	}
	base := m.namer.Pick(cands...)
	if base == "" {
		base = "trawl-" + time.Now().Format("20060102-150405")
	}
	out, ext, info, err := m.verify(ctx, j, dl)
	if err != nil {
		m.quarantine(j, dl.path, base, ext)
		return err
	}

	sum, err := media.SHA256(out)
	if err != nil {
		return err
	}
	st, err := os.Stat(out)
	if err != nil {
		return err
	}
	folder, _ := m.cfg.Folder(req.Folder)
	m.update(j, func(j *Job) { j.SHA256, j.Size, j.Media = sum, st.Size(), info })

	dedupe := req.Dedupe
	if dedupe == "" {
		dedupe = m.cfg.Dedupe
	}
	if dedupe != "off" {
		if dup := findDuplicate(folder.Path, st.Size(), sum); dup != "" {
			if dedupe == "skip" {
				// Hold the file so the user can still keep it without downloading again.
				held, err := naming.Place(out, filepath.Join(m.cfg.DataDir, "duplicates"), j.ID+m.cfg.NameSeparator+base, ext, m.cfg.NameSeparator)
				if err != nil {
					return err
				}
				m.update(j, func(j *Job) { j.DupOf, j.Held, j.HeldName = dup, held, base+ext })
				return errDuplicate
			}
			m.note(j, "identical to %s", filepath.Base(dup))
		}
	}
	final, err := naming.Place(out, folder.Path, base, ext, m.cfg.NameSeparator)
	if err != nil {
		return err
	}
	m.update(j, func(j *Job) { j.Output = final })
	return nil
}

// transfer downloads the URL as HLS or as a plain file.
func (m *Manager) transfer(ctx context.Context, j *Job, r *run, work string, hdr http.Header, src string) (*download, error) {
	u, _ := url.Parse(src)
	p := strings.ToLower(u.Path)
	if !strings.HasSuffix(p, ".m3u8") && !strings.HasSuffix(p, ".m3u") {
		m.update(j, func(j *Job) { j.Kind = "http" })
		d := &httpdl.Downloader{Client: m.client, Header: hdr, Workers: m.cfg.JobConnections, ChunkSize: m.cfg.ChunkSize}
		dst := filepath.Join(work, "download")
		res, err := d.Download(ctx, src, dst, func(done, total int64) {
			r.bytes.Store(done)
			r.total.Store(total)
		})
		if err != nil && !errors.Is(err, httpdl.ErrPlaylist) {
			return nil, err
		}
		if err == nil && res.Connections > 0 {
			m.note(j, "server allowed only %d parallel connection(s)", res.Connections)
		}
		if err == nil {
			ctype, _ := media.Sniff(dst)
			if ctype != "application/vnd.apple.mpegurl" {
				return &download{
					path:  dst,
					names: []string{res.Filename, page.Name(res.FinalURL)},
					ctype: ctype,
					final: res.FinalURL,
				}, nil
			}
		}
		os.Remove(dst)
		r.bytes.Store(0)
		r.total.Store(0)
	}
	return m.transferHLS(ctx, j, r, work, hdr, src)
}

func (m *Manager) transferHLS(ctx context.Context, j *Job, r *run, work string, hdr http.Header, src string) (*download, error) {
	req := j.Request
	m.update(j, func(j *Job) { j.Kind = "hls" })
	plan, err := hls.Load(ctx, m.client, hdr, src, req.Upgrade == nil || *req.Upgrade)
	if err != nil {
		return nil, err
	}
	for _, n := range plan.Notes {
		m.note(j, "%s", n)
	}
	segs := len(plan.Video.Segments)
	if plan.Audio != nil {
		segs += len(plan.Audio.Segments)
	}
	r.segTotal.Store(int64(segs))

	d := &hls.Downloader{Client: m.client, Header: hdr, Workers: m.cfg.JobConnections}
	var baseBytes int64
	var baseSegs int
	grab := func(pl *hls.Media, name string) (string, error) {
		ext := ".ts"
		if pl.Segments[0].Init != nil {
			ext = ".mp4"
		}
		dst := filepath.Join(work, name+ext)
		var last int64
		err := d.Download(ctx, pl, dst, func(b int64, s int) {
			last = b
			r.bytes.Store(baseBytes + b)
			r.segDone.Store(int64(baseSegs + s))
		})
		baseBytes += last
		baseSegs += len(pl.Segments)
		return dst, err
	}
	video, err := grab(plan.Video, "video")
	if err != nil {
		return nil, err
	}
	inputs := []string{video}
	if plan.Audio != nil {
		audio, err := grab(plan.Audio, "audio")
		if err != nil {
			return nil, fmt.Errorf("audio: %w", err)
		}
		inputs = append(inputs, audio)
	}

	out := filepath.Join(work, "remux.mp4")
	if err := media.Remux(ctx, inputs, out); err != nil {
		mkv := filepath.Join(work, "remux.mkv")
		if err2 := media.Remux(ctx, inputs, mkv); err2 != nil {
			return nil, fmt.Errorf("remux: %w", err)
		}
		m.note(j, "streams do not fit in mp4, saved as mkv")
		out = mkv
	}
	for _, in := range inputs {
		os.Remove(in)
	}
	pu, _ := url.Parse(plan.Source)
	return &download{
		path:     out,
		isHLS:    true,
		names:    []string{path.Base(pu.Path), path.Base(strings.TrimSuffix(path.Dir(pu.Path), "/"))},
		ctype:    "video/mp4",
		expected: media.Expect{Duration: plan.Video.Duration, Height: plan.Height},
	}, nil
}

// verify checks the downloaded file and decides its extension. It may remux
// the file, so it returns the path to use from now on.
func (m *Manager) verify(ctx context.Context, j *Job, dl *download) (string, string, *media.Info, error) {
	level := j.Verify
	if level == "" {
		level = m.cfg.VerifyLevel
	}
	candExt := ""
	for _, n := range dl.names {
		if _, e := naming.SplitExt(n); e != "" && e != ".m3u8" {
			candExt = e
			break
		}
	}
	if dl.ctype == "text/html" && candExt != ".html" && candExt != ".htm" {
		return "", candExt, nil, errors.New("server sent a web page instead of the file (link expired or missing headers?)")
	}

	out, ext := dl.path, ""
	var info *media.Info
	if dl.isHLS || media.IsMedia(dl.ctype) || media.IsMediaExt(candExt) {
		var err error
		info, err = media.Probe(ctx, out)
		if err != nil && level != "transfer" {
			return "", candExt, nil, err
		}
		if info != nil && level != "transfer" {
			st, err := os.Stat(out)
			if err != nil {
				return "", "", nil, err
			}
			e := dl.expected
			e.MinSize, e.Tolerance, e.RequireAudio = m.cfg.MinSize, m.cfg.DurationTolerance, m.cfg.RequireAudio
			warnings, err := media.Check(info, st.Size(), e)
			if err != nil {
				return "", media.ExtFor(info), info, err
			}
			for _, w := range warnings {
				m.note(j, "%s", w)
			}
		}
		if level == "decode" {
			if err := media.Decode(ctx, out); err != nil {
				return "", candExt, info, err
			}
		}
		if info != nil {
			ext = media.ExtFor(info)
		}
	}
	if ext == "" {
		ext = candExt
	}
	if ext == "" {
		ext = media.ExtForType(dl.ctype)
	}
	if ruled := naming.ApplyRules(ext, m.cfg.ExtRules); ruled != ext {
		if info != nil && media.NeedsRemux(info, ruled) {
			conv := filepath.Join(filepath.Dir(out), "convert"+ruled)
			if err := media.Remux(ctx, []string{out}, conv); err != nil {
				m.note(j, "could not convert to %s, keeping %s: %v", ruled, ext, err)
				return out, ext, info, nil
			}
			os.Remove(out)
			out = conv
		}
		ext = ruled
	}
	return out, ext, info, nil
}

// quarantine keeps a file that failed verification in DATA/failed.
func (m *Manager) quarantine(j *Job, path, base, ext string) {
	if _, err := os.Stat(path); err != nil {
		return
	}
	dst, err := naming.Place(path, filepath.Join(m.cfg.DataDir, "failed"), j.ID+m.cfg.NameSeparator+base, ext, m.cfg.NameSeparator)
	if err != nil {
		m.log.Error("quarantine", "id", j.ID, "err", err)
		return
	}
	m.update(j, func(j *Job) { j.Failed = dst })
}

// findDuplicate returns a file in dir with the same size and hash, if any.
func findDuplicate(dir string, size int64, sum string) string {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return ""
	}
	for _, e := range entries {
		if !e.Type().IsRegular() {
			continue
		}
		fi, err := e.Info()
		if err != nil || fi.Size() != size {
			continue
		}
		p := filepath.Join(dir, e.Name())
		if s, err := media.SHA256(p); err == nil && s == sum {
			return p
		}
	}
	return ""
}

// buildHeader parses the user's header lines and adds Referer/Origin from the
// page URL unless they were given explicitly.
func buildHeader(req Request) http.Header {
	h := http.Header{}
	for _, line := range strings.Split(req.Headers, "\n") {
		k, v, ok := strings.Cut(line, ":")
		k = strings.TrimSpace(k)
		if ok && k != "" {
			h.Add(textproto.CanonicalMIMEHeaderKey(k), strings.TrimSpace(v))
		}
	}
	if p, err := url.Parse(req.PageURL); err == nil && req.PageURL != "" {
		if h.Get("Referer") == "" {
			h.Set("Referer", req.PageURL)
		}
		if h.Get("Origin") == "" {
			h.Set("Origin", p.Scheme+"://"+p.Host)
		}
	}
	return h
}

// webPage is a fetched HTML page and the URL it came from after redirects.
type webPage struct {
	data []byte
	url  *url.URL
}

const maxPage = 4 << 20

// fetchPage reads a web page the way a browser opening it would: without the
// Referer and Origin meant for the media requests.
func (m *Manager) fetchPage(ctx context.Context, pageURL string, hdr http.Header) (*webPage, error) {
	h := hdr.Clone()
	h.Del("Origin")
	h.Del("Referer")
	data, final, err := m.client.Fetch(ctx, pageURL, h, maxPage)
	if err != nil {
		return nil, err
	}
	return &webPage{data, final}, nil
}

// readPage loads a downloaded file that turned out to be a web page.
func readPage(dl *download) (*webPage, error) {
	f, err := os.Open(dl.path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxPage))
	return &webPage{data, dl.final}, err
}

// cand is a video URL and the page it was found on, which becomes the Referer.
// played marks the URL the browser was playing.
type cand struct {
	url, ref string
	played   bool
}

// maxTries is how many candidates a job tries when the server refuses one.
// Candidates on a host that already refused (401, 403) are skipped and do not
// count.
const maxTries = 3

// maxCands is how many candidates pick returns for transferFirst to go through.
const maxCands = 20

// transferFirst downloads the first candidate the server lets through. A
// refused link (401, 403, 404, 410) moves on to the next one: the URL the
// browser played can sit behind bot protection that its CDN link does not.
// Bot protection covers a whole host, so after a 401 or 403 the host's other
// links are skipped. Files whose URLs name no resolution are tried largest
// first. When the browser told the length of the video it plays, a download
// of another length (an ad) moves on to the next candidate too.
func (m *Manager) transferFirst(ctx context.Context, j *Job, r *run, work string, req Request, hdr http.Header, cands []cand) (*download, error) {
	var err error
	blocked := map[string]bool{}
	tries := 0
	sorted := false
	var wrong []string
	var wrongErr error
	for i := 0; i < len(cands); i++ {
		c := cands[i]
		u, perr := url.Parse(c.url)
		if perr == nil && blocked[u.Host] {
			continue
		}
		if tries == maxTries {
			break
		}
		if !sorted && !c.played && page.Unnamed(c.url) {
			sorted = true
			m.bySize(ctx, j, req, hdr, cands[i:], blocked)
			c = cands[i]
			u, perr = url.Parse(c.url)
		}
		tries++
		if tries > 1 {
			m.note(j, "trying the next candidate: %s", c.url)
			r.bytes.Store(0)
			r.total.Store(0)
		}
		m.update(j, func(j *Job) { j.Found = c.url })
		var dl *download
		dl, err = m.transfer(ctx, j, r, work, withReferer(req, hdr, c.ref), c.url)
		if err == nil && req.Duration > 0 {
			if d := m.length(ctx, dl); d > 0 && math.Abs(d-req.Duration) > math.Max(req.Duration*0.2, 20) {
				m.note(j, "%s is %s long, but the browser plays %s: not the video (an ad?)", c.url, media.Clock(d), media.Clock(req.Duration))
				wrong = append(wrong, media.Clock(d))
				os.Remove(dl.path)
				wrongErr = fmt.Errorf("found only videos of the wrong length (%s; the browser plays %s): the video's own link may be blocked, see the notes", strings.Join(wrong, ", "), media.Clock(req.Duration))
				err = wrongErr
				continue
			}
		}
		var se *fetch.StatusError
		if err == nil || ctx.Err() != nil || !errors.As(err, &se) || !slices.Contains([]int{401, 403, 404, 410}, se.Code) {
			return dl, err
		}
		m.note(j, "%s: %v", c.url, err)
		if perr == nil && (se.Code == 401 || se.Code == 403) {
			blocked[u.Host] = true
		}
	}
	if wrongErr != nil {
		return nil, wrongErr
	}
	return nil, err
}

// length returns a download's length in seconds, or 0 if unknown.
func (m *Manager) length(ctx context.Context, dl *download) float64 {
	if dl.isHLS {
		return dl.expected.Duration
	}
	if !media.IsMedia(dl.ctype) {
		return 0
	}
	info, err := media.Probe(ctx, dl.path)
	if err != nil {
		return 0
	}
	return info.Duration
}

// maxProbes is how many unnamed files bySize asks for their size.
const maxProbes = 5

// bySize reorders the files in cands whose URLs name no resolution, largest
// first, in the places they hold: copies of a video in different qualities
// differ in size, and an ad is smaller than the video. The URL the browser
// played and files whose size is unknown keep their places.
func (m *Manager) bySize(ctx context.Context, j *Job, req Request, hdr http.Header, cands []cand, blocked map[string]bool) {
	var idx []int
	sizes := map[int]int64{}
	for i, c := range cands {
		u, err := url.Parse(c.url)
		if c.played || !page.Unnamed(c.url) || err != nil || blocked[u.Host] {
			continue
		}
		if n := m.size(ctx, withReferer(req, hdr, c.ref), c.url); n > 0 {
			idx = append(idx, i)
			sizes[i] = n
		}
		if len(sizes) == maxProbes {
			break
		}
	}
	if len(idx) < 2 {
		return
	}
	order := slices.Clone(idx)
	slices.SortStableFunc(order, func(a, b int) int { return cmp.Compare(sizes[b], sizes[a]) })
	moved := make([]cand, len(order))
	var desc []string
	for k, i := range order {
		moved[k] = cands[i]
		desc = append(desc, fmt.Sprintf("%.0f MiB", float64(sizes[i])/(1<<20)))
	}
	for k, i := range idx {
		cands[i] = moved[k]
	}
	m.note(j, "%d links name no resolution; trying the largest first (%s)", len(order), strings.Join(desc, ", "))
}

// size asks for the first byte of a file and returns its total size, or -1.
func (m *Manager) size(ctx context.Context, hdr http.Header, u string) int64 {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	resp, body, err := m.client.Get(ctx, u, hdr, "bytes=0-0")
	if err != nil {
		return -1
	}
	body.Close()
	if resp.StatusCode == http.StatusPartialContent {
		if _, total, ok := strings.Cut(resp.Header.Get("Content-Range"), "/"); ok {
			if n, err := strconv.ParseInt(strings.TrimSpace(total), 10, 64); err == nil {
				return n
			}
		}
		return -1
	}
	return resp.ContentLength
}

// pick chooses the videos to download, best first, from the URLs the
// bookmarklet saw in the browser and those in the page's HTML. When there are
// none, it looks in up to three iframes (embedded players): those the
// bookmarklet saw, then those in the page's HTML. pg is nil when the page
// could not be read. It returns up to maxCands candidates, none of them
// previews or ads.
func (m *Manager) pick(ctx context.Context, j *Job, playing, browser, browserFrames []string, pg *webPage, hdr http.Header) ([]cand, error) {
	var list []cand
	add := func(urls []string, ref string) {
		for _, u := range urls {
			list = append(list, cand{u, ref, false})
		}
	}
	// What the browser was playing beats anything ranked by its URL.
	var played string
	for _, u := range page.Clean(playing, nil, true) {
		if !page.IsExtra(u) {
			played = u
			break
		}
	}
	add(page.Clean(playing, nil, true), "")
	add(page.Clean(browser, nil, true), "")
	if pg != nil {
		add(page.Find(pg.data, pg.url), "")
	}
	if len(list) == 0 {
		var frames []string
		for _, f := range browserFrames {
			if isHTTP(f) && !slices.Contains(frames, f) {
				frames = append(frames, f)
			}
		}
		// The page the iframes sit in: the one read, or the one the browser showed.
		referer := j.Request.PageURL
		if pg != nil {
			referer = pg.url.String()
			for _, f := range page.Iframes(pg.data, pg.url) {
				if !slices.Contains(frames, f) {
					frames = append(frames, f)
				}
			}
		}
		if len(browserFrames) > 0 {
			m.note(j, "the browser saw %d embedded player(s)", len(browserFrames))
		} else if pg == nil {
			m.note(j, "the browser sent no embedded players: use the bookmarklet from the video page")
		}
		for _, f := range frames[:min(len(frames), 3)] {
			h := hdr.Clone()
			h.Set("Referer", referer)
			h.Del("Origin")
			data, final, err := m.client.Fetch(ctx, f, h, maxPage)
			if err != nil {
				m.note(j, "could not read embedded player %s: %v", f, err)
				continue
			}
			found := page.Find(data, final)
			if api := page.StreamAPI(final); len(found) == 0 && api != "" {
				// The player loads its stream from a JSON API.
				h.Set("Referer", final.String())
				if data, apiURL, err := m.client.Fetch(ctx, api, h, maxPage); err == nil {
					found = page.Find(data, apiURL)
				}
			}
			if len(found) == 0 {
				m.note(j, "no video in embedded player %s", f)
			}
			add(found, final.String())
		}
	}
	if len(list) == 0 {
		return nil, errors.New("no video or playlist found on the page (the player may build its URL in JavaScript: use the bookmarklet while the video plays, or paste the .m3u8 link)")
	}
	ref := map[string]string{}
	var urls []string
	for _, c := range list {
		if _, ok := ref[c.url]; !ok {
			ref[c.url] = c.ref
			urls = append(urls, c.url)
		}
	}
	urls = page.Best(urls)
	how := "found on page"
	if played != "" {
		urls = append([]string{played}, slices.DeleteFunc(urls, func(u string) bool { return u == played })...)
		how = "playing in the browser"
	}
	if page.IsExtra(urls[0]) {
		return nil, fmt.Errorf("only previews, trailers or ads found on the page (%s); press play and use the bookmarklet, or paste the video link", strings.Join(urls[:min(len(urls), 3)], " "))
	}
	m.update(j, func(j *Job) { j.Found = urls[0] })
	m.note(j, "%s: %s", how, urls[0])
	if n := len(urls) - 1; n > 0 {
		m.note(j, "%d other candidate(s), use Retry with new URL to pick one: %s", n, strings.Join(urls[1:min(len(urls), 4)], " "))
	}
	var out []cand
	for _, u := range urls {
		if len(out) == maxCands || page.IsExtra(u) {
			break
		}
		out = append(out, cand{u, ref[u], u == played})
	}
	return out, nil
}

// withReferer makes ref the Referer and Origin unless the user set them.
func withReferer(req Request, hdr http.Header, ref string) http.Header {
	if ref == "" {
		return hdr
	}
	user := buildHeader(Request{Headers: req.Headers})
	h := hdr.Clone()
	if user.Get("Referer") == "" {
		h.Set("Referer", ref)
	}
	if p, err := url.Parse(ref); err == nil && user.Get("Origin") == "" {
		h.Set("Origin", p.Scheme+"://"+p.Host)
	}
	return h
}

// looksLikeMedia reports whether a URL names a playlist or media file, so a
// web page in its place is an error rather than something to search.
func looksLikeMedia(u string) bool {
	p, err := url.Parse(u)
	if err != nil {
		return false
	}
	ext := strings.ToLower(path.Ext(p.Path))
	return ext == ".m3u8" || ext == ".m3u" || media.IsMediaExt(ext)
}

func (m *Manager) sendNotify(j Job) {
	name := filepath.Base(j.Output)
	if name == "." || name == "" {
		name = cmp.Or(j.Found, j.URL, j.PageURL)
	}
	var title, msg string
	switch j.State {
	case Done:
		title = "trawl: downloaded"
		msg = fmt.Sprintf("%s (%s)", name, humanSize(j.Size))
		if j.Media != nil && j.Media.Height > 0 {
			msg += fmt.Sprintf(", %dp, %s", j.Media.Height, media.Clock(j.Media.Duration))
		}
	case Duplicate:
		title, msg = "trawl: duplicate", fmt.Sprintf("already have %s (open trawl to keep a copy anyway)", filepath.Base(j.DupOf))
	default:
		title, msg = "trawl: failed", fmt.Sprintf("%s: %s", cmp.Or(j.URL, j.PageURL), j.Error)
	}
	if err := notify.Send(m.ctx, m.cfg.NotifyURL, title, msg); err != nil {
		m.log.Warn("notify", "err", err)
	}
}

func humanSize(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for v := n / unit; v >= unit; v /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}
