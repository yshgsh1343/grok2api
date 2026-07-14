// Package importjob 提供 pool 风格的异步账号导入任务：
// 上传暂存 → 后台解析/换票/批写 → 可查询进度与失败清单。
package importjob

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	accountapp "github.com/chenyme/grok2api/backend/internal/application/account"
)

var (
	ErrNotFound     = errors.New("import job not found")
	ErrBusy         = errors.New("import job queue is full")
	ErrClosed       = errors.New("import job manager is closed")
	ErrInvalidMode  = errors.New("invalid import mode")
	ErrEmptyUpload  = errors.New("empty upload")
	ErrUploadLarge  = errors.New("upload too large")
	ErrInvalidPath  = errors.New("invalid staging path")
	ErrNotReady     = errors.New("import job manager is not configured")
)

const (
	ModeBuildOAuth = "build_oauth"
	ModeWebSSO     = "web_sso"
	ModeSSOToBuild = "sso_to_build"

	StateQueued    = "queued"
	StateRunning   = "running"
	StateSucceeded = "succeeded"
	StateFailed    = "failed"
	StateCanceled  = "canceled"

	PhaseStaging     = "staging"
	PhaseParsing     = "parsing"
	PhaseConverting  = "converting"
	PhaseWriting     = "writing"
	PhaseEnqueueSync = "enqueue_sync"
	PhaseDone        = "done"

	defaultMaxConcurrent = 2
	defaultMaxKeep       = 100
	defaultJobTimeout    = 2 * time.Hour
	defaultStaleAfter    = 24 * time.Hour
	defaultMaxUpload     = 30 << 20
	maxFailuresKeep      = 1000
)

// Job 为对外可见的任务快照；绝不暴露服务端 staging 绝对路径。
type Job struct {
	ID           string                   `json:"id"`
	Mode         string                   `json:"mode"`
	State        string                   `json:"state"`
	Phase        string                   `json:"phase,omitempty"`
	Message      string                   `json:"message,omitempty"`
	SourceName   string                   `json:"sourceName,omitempty"`
	Total        int                      `json:"total"`
	OK           int                      `json:"ok"`
	Failed       int                      `json:"failed"`
	Skipped      int                      `json:"skipped"`
	Created      int                      `json:"created"`
	Updated      int                      `json:"updated"`
	SyncSkipped  bool                     `json:"syncSkipped"`
	Error        string                   `json:"error,omitempty"`
	Failures     []accountapp.SSOToBuildFailure `json:"failures,omitempty"`
	HasFailFile  bool                     `json:"hasFailureReport"`
	CreatedAt    time.Time                `json:"createdAt"`
	StartedAt    *time.Time               `json:"startedAt,omitempty"`
	FinishedAt   *time.Time               `json:"finishedAt,omitempty"`
}

type Options struct {
	MaxConcurrentJobs int
	MaxKeep           int
	JobTimeout        time.Duration
	StagingStaleAfter time.Duration
	MaxUploadBytes    int64
	// SkipInitialSync 默认对 sso_to_build 为 true；其余模式 false，可在 Submit 时覆盖。
	DefaultSkipInitialSync map[string]bool
}

type Importer interface {
	ImportCredentialDocumentsWithProgress(ctx context.Context, documents [][]byte, observer accountapp.ImportedAccountObserver, progress accountapp.BatchProgressObserver) (accountapp.ImportResult, error)
	ImportWebCredentialDocumentsWithProgress(ctx context.Context, documents [][]byte, observer accountapp.ImportedAccountObserver, progress accountapp.BatchProgressObserver) (accountapp.ImportResult, error)
	ImportSSOToBuildDocumentsWithProgress(ctx context.Context, documents [][]byte, observer accountapp.ImportedAccountObserver, progress accountapp.BatchProgressObserver) (accountapp.SSOToBuildImportResult, error)
}

type SyncEnqueuer interface {
	// Enqueue 异步补齐；实现方可忽略（nil）。
	Enqueue(accountIDs []uint64)
}

type Manager struct {
	mu       sync.Mutex
	opts     Options
	dataDir  string
	stageDir string
	failDir  string
	importer Importer
	syncer   SyncEnqueuer
	jobs     map[string]*jobRecord
	order    []string
	running  int
	uploading int
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	closed   bool
}

type jobRecord struct {
	pub      Job
	path     string
	failPath string
	cancel   context.CancelFunc
}

type SubmitRequest struct {
	Mode            string
	SourceName      string
	Documents       [][]byte
	SkipInitialSync *bool
}

func New(dataDir string, importer Importer, syncer SyncEnqueuer, opts Options) (*Manager, error) {
	if importer == nil {
		return nil, ErrNotReady
	}
	dataDir = strings.TrimSpace(dataDir)
	if dataDir == "" {
		dataDir = "./data"
	}
	if opts.MaxConcurrentJobs <= 0 {
		opts.MaxConcurrentJobs = defaultMaxConcurrent
	}
	if opts.MaxKeep <= 0 {
		opts.MaxKeep = defaultMaxKeep
	}
	if opts.JobTimeout <= 0 {
		opts.JobTimeout = defaultJobTimeout
	}
	if opts.StagingStaleAfter <= 0 {
		opts.StagingStaleAfter = defaultStaleAfter
	}
	if opts.MaxUploadBytes <= 0 {
		opts.MaxUploadBytes = defaultMaxUpload
	}
	if opts.DefaultSkipInitialSync == nil {
		opts.DefaultSkipInitialSync = map[string]bool{
			ModeSSOToBuild: true,
			ModeBuildOAuth: false,
			ModeWebSSO:     false,
		}
	}
	stageDir := filepath.Join(dataDir, "import-staging")
	failDir := filepath.Join(dataDir, "import-failures")
	if err := os.MkdirAll(stageDir, 0o700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(failDir, 0o700); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		opts:     opts,
		dataDir:  dataDir,
		stageDir: stageDir,
		failDir:  failDir,
		importer: importer,
		syncer:   syncer,
		jobs:     make(map[string]*jobRecord),
		ctx:      ctx,
		cancel:   cancel,
	}
	m.cleanupStaleLocked(time.Now())
	return m, nil
}

func (m *Manager) Close(ctx context.Context) error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	m.cancel()
	for _, rec := range m.jobs {
		if rec.cancel != nil {
			rec.cancel()
		}
	}
	m.mu.Unlock()
	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func NormalizeMode(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "auto":
		return ModeSSOToBuild, nil
	case ModeBuildOAuth, "build", "oauth", "json":
		return ModeBuildOAuth, nil
	case ModeWebSSO, "web", "sso":
		return ModeWebSSO, nil
	case ModeSSOToBuild, "sso-build", "to_build", "to-build":
		return ModeSSOToBuild, nil
	default:
		return "", fmt.Errorf("%w: %s", ErrInvalidMode, raw)
	}
}

// StageUpload 将上传内容写入 staging，返回临时路径（仅 manager 内部使用）。
func (m *Manager) StageUpload(r io.Reader, sourceName string) (path string, size int64, err error) {
	if m == nil {
		return "", 0, ErrNotReady
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return "", 0, ErrClosed
	}
	if m.running+m.uploading >= m.opts.MaxConcurrentJobs {
		m.mu.Unlock()
		return "", 0, ErrBusy
	}
	m.uploading++
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		m.uploading--
		m.mu.Unlock()
	}()

	id, err := randomHex(12)
	if err != nil {
		return "", 0, err
	}
	safe := sanitizeSourceName(sourceName)
	tmp := filepath.Join(m.stageDir, fmt.Sprintf("%s_%s.part", id, safe))
	final := filepath.Join(m.stageDir, fmt.Sprintf("%s_%s.bin", id, safe))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return "", 0, err
	}
	limited := io.LimitReader(r, m.opts.MaxUploadBytes+1)
	n, err := io.Copy(f, limited)
	closeErr := f.Close()
	if err != nil {
		_ = os.Remove(tmp)
		return "", 0, err
	}
	if closeErr != nil {
		_ = os.Remove(tmp)
		return "", 0, closeErr
	}
	if n == 0 {
		_ = os.Remove(tmp)
		return "", 0, ErrEmptyUpload
	}
	if n > m.opts.MaxUploadBytes {
		_ = os.Remove(tmp)
		return "", 0, ErrUploadLarge
	}
	if err := os.Rename(tmp, final); err != nil {
		_ = os.Remove(tmp)
		return "", 0, err
	}
	return final, n, nil
}

// SubmitStaged 提交已暂存文件（单文件合并为 documents[0]）。
func (m *Manager) SubmitStaged(mode, sourceName, stagedPath string, skipInitialSync *bool) (Job, error) {
	data, err := os.ReadFile(stagedPath)
	if err != nil {
		return Job{}, err
	}
	// 提交后删除 staging 原件；任务内存持有内容。
	_ = os.Remove(stagedPath)
	return m.Submit(SubmitRequest{
		Mode: mode, SourceName: sourceName, Documents: [][]byte{data}, SkipInitialSync: skipInitialSync,
	})
}

// SubmitDocuments 直接提交内存文档（多文件）。
func (m *Manager) SubmitDocuments(mode, sourceName string, documents [][]byte, skipInitialSync *bool) (Job, error) {
	return m.Submit(SubmitRequest{
		Mode: mode, SourceName: sourceName, Documents: documents, SkipInitialSync: skipInitialSync,
	})
}

func (m *Manager) Submit(req SubmitRequest) (Job, error) {
	if m == nil {
		return Job{}, ErrNotReady
	}
	mode, err := NormalizeMode(req.Mode)
	if err != nil {
		return Job{}, err
	}
	if len(req.Documents) == 0 {
		return Job{}, ErrEmptyUpload
	}
	totalBytes := 0
	for _, d := range req.Documents {
		totalBytes += len(d)
	}
	if totalBytes == 0 {
		return Job{}, ErrEmptyUpload
	}
	if int64(totalBytes) > m.opts.MaxUploadBytes {
		return Job{}, ErrUploadLarge
	}

	skip := m.opts.DefaultSkipInitialSync[mode]
	if req.SkipInitialSync != nil {
		skip = *req.SkipInitialSync
	}

	id, err := randomHex(8)
	if err != nil {
		return Job{}, err
	}
	now := time.Now().UTC()
	rec := &jobRecord{
		pub: Job{
			ID: id, Mode: mode, State: StateQueued, Phase: PhaseStaging,
			Message: "排队中", SourceName: sanitizeSourceName(req.SourceName),
			SyncSkipped: skip, CreatedAt: now,
		},
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return Job{}, ErrClosed
	}
	if m.running+m.uploading >= m.opts.MaxConcurrentJobs {
		m.mu.Unlock()
		return Job{}, ErrBusy
	}
	// 把文档落到 ready 文件，避免进程内持有超大切片过久；多文档用 JSON 数组包一层。
	readyPath := filepath.Join(m.stageDir, id+".ready.json")
	payload, _ := json.Marshal(req.Documents)
	if err := os.WriteFile(readyPath, payload, 0o600); err != nil {
		m.mu.Unlock()
		return Job{}, err
	}
	rec.path = readyPath
	m.jobs[id] = rec
	m.order = append(m.order, id)
	m.running++
	m.trimLocked()
	m.wg.Add(1)
	m.mu.Unlock()

	go m.run(id)
	return m.snapshot(id)
}

func (m *Manager) List(limit int) []Job {
	m.mu.Lock()
	defer m.mu.Unlock()
	if limit <= 0 || limit > len(m.order) {
		limit = len(m.order)
	}
	out := make([]Job, 0, limit)
	for i := len(m.order) - 1; i >= 0 && len(out) < limit; i-- {
		if rec, ok := m.jobs[m.order[i]]; ok {
			out = append(out, rec.pub)
		}
	}
	return out
}

func (m *Manager) Get(id string) (Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.jobs[id]
	if !ok {
		return Job{}, ErrNotFound
	}
	return rec.pub, nil
}

// FailureReport 返回失败清单 JSON 字节（若存在）。
func (m *Manager) FailureReport(id string) ([]byte, error) {
	m.mu.Lock()
	rec, ok := m.jobs[id]
	path := ""
	if ok {
		path = rec.failPath
	}
	m.mu.Unlock()
	if !ok {
		return nil, ErrNotFound
	}
	if path == "" {
		return nil, os.ErrNotExist
	}
	return os.ReadFile(path)
}

func (m *Manager) run(id string) {
	defer m.wg.Done()
	defer func() {
		m.mu.Lock()
		m.running--
		if rec := m.jobs[id]; rec != nil && rec.path != "" {
			_ = os.Remove(rec.path)
			rec.path = ""
		}
		m.mu.Unlock()
	}()

	m.patch(id, func(j *Job) {
		j.State = StateRunning
		now := time.Now().UTC()
		j.StartedAt = &now
		j.Phase = PhaseParsing
		j.Message = "解析输入"
	})

	rec := m.get(id)
	if rec == nil {
		return
	}
	raw, err := os.ReadFile(rec.path)
	if err != nil {
		m.fail(id, err)
		return
	}
	var documents [][]byte
	if err := json.Unmarshal(raw, &documents); err != nil {
		// 兼容单文件裸字节
		documents = [][]byte{raw}
	}

	jobCtx, cancel := context.WithTimeout(m.ctx, m.opts.JobTimeout)
	defer cancel()
	m.mu.Lock()
	if rec2 := m.jobs[id]; rec2 != nil {
		rec2.cancel = cancel
	}
	m.mu.Unlock()

	skip := rec.pub.SyncSkipped
	mode := rec.pub.Mode

	var observer accountapp.ImportedAccountObserver
	var pendingIDs []uint64
	var pendingMu sync.Mutex
	if !skip && m.syncer != nil {
		observer = func(accountID uint64) error {
			pendingMu.Lock()
			pendingIDs = append(pendingIDs, accountID)
			pendingMu.Unlock()
			return nil
		}
	}

	progress := func(completed, total int) error {
		m.patch(id, func(j *Job) {
			if total > j.Total {
				j.Total = total
			}
			if completed > j.OK+j.Failed {
				// converting/writing 阶段用 completed 表示已处理数
				j.OK = completed
			}
			if j.Phase == PhaseParsing {
				j.Phase = PhaseConverting
				j.Message = "处理中"
			}
		})
		return jobCtx.Err()
	}

	switch mode {
	case ModeBuildOAuth:
		m.patch(id, func(j *Job) { j.Phase = PhaseWriting; j.Message = "写入 Build 账号" })
		res, err := m.importer.ImportCredentialDocumentsWithProgress(jobCtx, documents, observer, progress)
		if err != nil {
			m.fail(id, err)
			return
		}
		m.completeOK(id, res.Created, res.Updated, 0, 0, res.AccountIDs, nil, skip)
	case ModeWebSSO:
		m.patch(id, func(j *Job) { j.Phase = PhaseWriting; j.Message = "写入 Web SSO 账号" })
		res, err := m.importer.ImportWebCredentialDocumentsWithProgress(jobCtx, documents, observer, progress)
		if err != nil {
			m.fail(id, err)
			return
		}
		m.completeOK(id, res.Created, res.Updated, 0, 0, res.AccountIDs, nil, skip)
	case ModeSSOToBuild:
		m.patch(id, func(j *Job) { j.Phase = PhaseConverting; j.Message = "SSO 换票中（Device Flow）" })
		// 细粒度进度：service 内部会在 converting/writing 回调
		detailProgress := func(completed, total int) error {
			m.patch(id, func(j *Job) {
				if total > j.Total {
					j.Total = total
				}
				// completed 表示已处理（成功+失败进度由 service 聚合前的序号）
				if completed >= 0 {
					j.OK = completed
				}
				if j.Phase != PhaseWriting {
					j.Phase = PhaseConverting
					j.Message = "SSO 换票中（Device Flow）"
				}
			})
			return jobCtx.Err()
		}
		res, err := m.importer.ImportSSOToBuildDocumentsWithProgress(jobCtx, documents, observer, detailProgress)
		if err != nil {
			// 部分成功仍落库结果
			if res.Created+res.Updated > 0 {
				m.completePartial(id, res, skip, err)
				return
			}
			m.fail(id, err)
			return
		}
		m.completeOK(id, res.Created, res.Updated, res.Failed, res.Skipped, res.AccountIDs, res.Failures, skip)
	default:
		m.fail(id, fmt.Errorf("%w: %s", ErrInvalidMode, mode))
	}

	if !skip && m.syncer != nil {
		pendingMu.Lock()
		ids := append([]uint64(nil), pendingIDs...)
		pendingMu.Unlock()
		if len(ids) > 0 {
			m.patch(id, func(j *Job) {
				j.Phase = PhaseEnqueueSync
				j.Message = "已入队初始同步"
			})
			m.syncer.Enqueue(ids)
		}
	}
}

func (m *Manager) completeOK(id string, created, updated, failed, skipped int, accountIDs []uint64, failures []accountapp.SSOToBuildFailure, skip bool) {
	failPath := m.writeFailures(id, failures)
	now := time.Now().UTC()
	m.patch(id, func(j *Job) {
		j.State = StateSucceeded
		j.Phase = PhaseDone
		j.Message = "完成"
		j.Created = created
		j.Updated = updated
		j.Failed = failed
		j.Skipped = skipped
		j.OK = created + updated
		j.Total = max(j.Total, j.OK+j.Failed+j.Skipped)
		j.SyncSkipped = skip
		j.Failures = clipFailures(failures)
		j.HasFailFile = failPath != ""
		j.FinishedAt = &now
	})
	if failPath != "" {
		m.mu.Lock()
		if rec := m.jobs[id]; rec != nil {
			rec.failPath = failPath
		}
		m.mu.Unlock()
	}
	_ = accountIDs
}

func (m *Manager) completePartial(id string, res accountapp.SSOToBuildImportResult, skip bool, err error) {
	failPath := m.writeFailures(id, res.Failures)
	now := time.Now().UTC()
	m.patch(id, func(j *Job) {
		j.State = StateSucceeded
		j.Phase = PhaseDone
		j.Message = "部分完成"
		j.Created = res.Created
		j.Updated = res.Updated
		j.Failed = res.Failed
		j.Skipped = res.Skipped
		j.OK = res.Created + res.Updated
		j.Error = safeErr(err)
		j.SyncSkipped = skip
		j.Failures = clipFailures(res.Failures)
		j.HasFailFile = failPath != ""
		j.FinishedAt = &now
	})
	if failPath != "" {
		m.mu.Lock()
		if rec := m.jobs[id]; rec != nil {
			rec.failPath = failPath
		}
		m.mu.Unlock()
	}
}

func (m *Manager) fail(id string, err error) {
	now := time.Now().UTC()
	m.patch(id, func(j *Job) {
		j.State = StateFailed
		j.Phase = PhaseDone
		j.Message = "失败"
		j.Error = safeErr(err)
		j.FinishedAt = &now
	})
}

func (m *Manager) writeFailures(id string, failures []accountapp.SSOToBuildFailure) string {
	if len(failures) == 0 {
		return ""
	}
	path := filepath.Join(m.failDir, id+".json")
	data, err := json.MarshalIndent(failures, "", "  ")
	if err != nil {
		return ""
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		return ""
	}
	return path
}

func (m *Manager) get(id string) *jobRecord {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.jobs[id]
}

func (m *Manager) snapshot(id string) (Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.jobs[id]
	if !ok {
		return Job{}, ErrNotFound
	}
	return rec.pub, nil
}

func (m *Manager) patch(id string, fn func(*Job)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if rec, ok := m.jobs[id]; ok {
		fn(&rec.pub)
	}
}

func (m *Manager) trimLocked() {
	for len(m.order) > m.opts.MaxKeep {
		old := m.order[0]
		m.order = m.order[1:]
		if rec, ok := m.jobs[old]; ok {
			if rec.pub.State == StateRunning || rec.pub.State == StateQueued {
				// 不删活跃任务
				m.order = append(m.order, old)
				break
			}
			if rec.path != "" {
				_ = os.Remove(rec.path)
			}
			if rec.failPath != "" {
				_ = os.Remove(rec.failPath)
			}
			delete(m.jobs, old)
		}
	}
}

func (m *Manager) cleanupStaleLocked(now time.Time) {
	entries, err := os.ReadDir(m.stageDir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		if now.Sub(info.ModTime()) > m.opts.StagingStaleAfter {
			_ = os.Remove(filepath.Join(m.stageDir, e.Name()))
		}
	}
}

func clipFailures(in []accountapp.SSOToBuildFailure) []accountapp.SSOToBuildFailure {
	if len(in) <= 50 {
		return in
	}
	return in[:50]
}

func safeErr(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	// 避免把超长上游 body 塞进 API
	if len(msg) > 500 {
		return msg[:500] + "…"
	}
	return msg
}

func sanitizeSourceName(name string) string {
	name = filepath.Base(strings.TrimSpace(name))
	if name == "" || name == "." || name == string(filepath.Separator) {
		return "upload"
	}
	var b strings.Builder
	for _, r := range name {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	out := b.String()
	if out == "" {
		return "upload"
	}
	if len(out) > 80 {
		out = out[:80]
	}
	return out
}

func randomHex(n int) (string, error) {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}
