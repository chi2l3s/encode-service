package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	pb "video-processor/proto"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/google/uuid"
	"github.com/joho/godotenv"
	"google.golang.org/grpc"
)

type VideoQuality struct {
	Name      string
	Width     int
	Height    int
	Bitrate   string
	AudioRate string
	Codec     string
}

var qualities = map[string]VideoQuality{
	"2160p": {Name: "2160p", Width: 3840, Height: 2160, Bitrate: "15000k", AudioRate: "192k", Codec: "libx264"},
	"1080p": {Name: "1080p", Width: 1920, Height: 1080, Bitrate: "5000k", AudioRate: "128k", Codec: "libx264"},
	"720p":  {Name: "720p", Width: 1280, Height: 720, Bitrate: "2800k", AudioRate: "128k", Codec: "libx264"},
	"480p":  {Name: "480p", Width: 854, Height: 480, Bitrate: "1400k", AudioRate: "96k", Codec: "libx264"},
	"360p":  {Name: "360p", Width: 640, Height: 360, Bitrate: "800k", AudioRate: "96k", Codec: "libx264"},
}

type Config struct {
	S3Endpoint   string
	S3Region     string
	S3Bucket     string
	S3AccessKey  string
	S3SecretKey  string
	MaxWorkers   int
	TempDir      string
	S3PathPrefix string
	GRPCPort     string
}

type Server struct {
	pb.UnimplementedVideoProcessorServer
	config       *Config
	s3Client     *s3.S3
	jobs         map[string]*Job
	jobsMu       sync.RWMutex
	progressSubs map[string][]chan *pb.ProgressUpdate
	subsMu       sync.RWMutex
}

type Job struct {
	ID          string
	Status      string
	Progress    map[string]*Progress
	Results     []*pb.ProcessedQuality
	Error       string
	CreatedAt   time.Time
	CompletedAt *time.Time
	MovieId     string
	ctx         context.Context
	cancel      context.CancelFunc
}

type Progress struct {
	Quality    string
	Percent    float64
	Speed      string
	LastUpdate time.Time
	mu         sync.Mutex
}

func buildS3Key(parts ...string) string {
	return strings.Join(parts, "/")
}

func NewServer(config *Config) (*Server, error) {
	sess, err := session.NewSession(&aws.Config{
		Endpoint:         aws.String(config.S3Endpoint),
		Region:           aws.String(config.S3Region),
		Credentials:      credentials.NewStaticCredentials(config.S3AccessKey, config.S3SecretKey, ""),
		S3ForcePathStyle: aws.Bool(true),
	})
	if err != nil {
		return nil, fmt.Errorf("не удалось создать S3 сессию: %v", err)
	}

	return &Server{
		config:       config,
		s3Client:     s3.New(sess),
		jobs:         make(map[string]*Job),
		progressSubs: make(map[string][]chan *pb.ProgressUpdate),
	}, nil
}

func (s *Server) ProcessVideo(ctx context.Context, req *pb.ProcessVideoRequest) (*pb.ProcessVideoResponse, error) {
	if req.VideoUrl == "" && req.S3Key == "" {
		return nil, fmt.Errorf("video_url или s3_key обязательны")
	}

	requestedQualities := req.Qualities
	if len(requestedQualities) == 0 {
		requestedQualities = []string{"1080p", "720p", "480p", "360p"}
	}

	jobID := uuid.New().String()
	jobCtx, cancel := context.WithCancel(context.Background())

	job := &Job{
		ID:        jobID,
		Status:    "pending",
		Progress:  make(map[string]*Progress),
		CreatedAt: time.Now(),
		MovieId:   req.MovieId,
		ctx:       jobCtx,
		cancel:    cancel,
	}

	for _, q := range requestedQualities {
		if _, exists := qualities[q]; exists {
			job.Progress[q] = &Progress{Quality: q, Percent: 0, LastUpdate: time.Now()}
		}
	}

	s.jobsMu.Lock()
	s.jobs[jobID] = job
	s.jobsMu.Unlock()

	go s.processVideo(job, req)

	return &pb.ProcessVideoResponse{
		JobId:   jobID,
		Message: "Video processing started",
	}, nil
}

func (s *Server) GetJobStatus(ctx context.Context, req *pb.GetJobStatusRequest) (*pb.GetJobStatusResponse, error) {
	s.jobsMu.RLock()
	job, exists := s.jobs[req.JobId]
	s.jobsMu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("job not found")
	}

	response := &pb.GetJobStatusResponse{
		JobId:     job.ID,
		Status:    job.Status,
		Progress:  make(map[string]*pb.QualityProgress),
		Results:   job.Results,
		Error:     job.Error,
		CreatedAt: job.CreatedAt.Unix(),
	}

	if job.CompletedAt != nil {
		response.CompletedAt = job.CompletedAt.Unix()
	}

	for quality, progress := range job.Progress {
		progress.mu.Lock()
		response.Progress[quality] = &pb.QualityProgress{
			Quality: progress.Quality,
			Percent: progress.Percent,
			Speed:   progress.Speed,
		}
		progress.mu.Unlock()
	}

	return response, nil
}

func (s *Server) CancelJob(ctx context.Context, req *pb.CancelJobRequest) (*pb.CancelJobResponse, error) {
	s.jobsMu.RLock()
	job, exists := s.jobs[req.JobId]
	s.jobsMu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("job not found")
	}

	if job.Status == "processing" || job.Status == "pending" {
		job.cancel()
		job.Status = "canceled"
	}

	return &pb.CancelJobResponse{Message: "Job cancelled"}, nil
}

func (s *Server) StreamProgress(req *pb.StreamProgressRequest, stream pb.VideoProcessor_StreamProgressServer) error {
	ch := make(chan *pb.ProgressUpdate, 100)

	s.subsMu.Lock()
	s.progressSubs[req.JobId] = append(s.progressSubs[req.JobId], ch)
	s.subsMu.Unlock()

	defer func() {
		s.subsMu.Lock()
		subs := s.progressSubs[req.JobId]
		for i, sub := range subs {
			if sub == ch {
				s.progressSubs[req.JobId] = append(subs[:i], subs[i+1:]...)
				break
			}
		}
		s.subsMu.Unlock()
		close(ch)
	}()

	for update := range ch {
		if err := stream.Send(update); err != nil {
			return err
		}
	}

	return nil
}

func (s *Server) broadcastProgress(jobID, quality, status string, percent float64, speed string) {
	s.subsMu.RLock()
	subs := s.progressSubs[jobID]
	s.subsMu.RUnlock()

	update := &pb.ProgressUpdate{
		JobId:   jobID,
		Quality: quality,
		Percent: percent,
		Speed:   speed,
		Status:  status,
	}

	for _, ch := range subs {
		select {
		case ch <- update:
		default:
		}
	}
}

func (s *Server) processVideo(job *Job, req *pb.ProcessVideoRequest) {
	job.Status = "processing"
	s.broadcastProgress(job.ID, "", "processing", 0, "")

	tempDir := filepath.Join(s.config.TempDir, job.ID)
	if err := os.MkdirAll(tempDir, 0755); err != nil {
		s.failJob(job, fmt.Sprintf("не удалось создать временную директорию: %v", err))
		return
	}
	defer os.RemoveAll(tempDir)

	inputPath := filepath.Join(tempDir, "input_video")

	if req.VideoUrl != "" {
		if err := s.downloadFile(inputPath, req.VideoUrl); err != nil {
			s.failJob(job, fmt.Sprintf("не удалось скачать видео: %v", err))
			return
		}
	} else {
		if err := s.downloadFromS3(inputPath, req.S3Key); err != nil {
			s.failJob(job, fmt.Sprintf("не удалось скачать из S3: %v", err))
			return
		}
	}

	duration, err := s.getDuration(inputPath)
	if err != nil {
		s.failJob(job, fmt.Sprintf("не удалось получить длительность: %v", err))
		return
	}

	log.Printf("[%s] Начинается обработка видео, длительность: %.2f сек", job.ID, duration)

	var wg sync.WaitGroup
	semaphore := make(chan struct{}, s.config.MaxWorkers)
	results := make(chan *pb.ProcessedQuality, len(job.Progress))
	errors := make(chan error, len(job.Progress))

	for qualityName := range job.Progress {
		quality := qualities[qualityName]
		wg.Add(1)
		go func(q VideoQuality) {
			defer wg.Done()
			semaphore <- struct{}{}
			defer func() { <-semaphore }()

			result, err := s.processQualityHLS(job, q, inputPath, tempDir, duration)
			if err != nil {
				errors <- fmt.Errorf("[%s] %v", q.Name, err)
				return
			}

			results <- result
			log.Printf("[%s] ✓ %s успешно обработан и загружен", job.ID, q.Name)
		}(quality)
	}

	wg.Wait()
	close(results)
	close(errors)

	var errorList []error
	for err := range errors {
		errorList = append(errorList, err)
	}

	var resultList []*pb.ProcessedQuality
	for result := range results {
		resultList = append(resultList, result)
	}

	if len(errorList) > 0 {
		errMsg := "Обработка завершена с ошибками:\n"
		for _, err := range errorList {
			errMsg += fmt.Sprintf("  - %v\n", err)
		}
		s.failJob(job, errMsg)
		return
	}

	if err := s.createMasterPlaylist(job, resultList, tempDir); err != nil {
		s.failJob(job, fmt.Sprintf("не удалось создать master playlist: %v", err))
		return
	}

	now := time.Now()
	job.Status = "completed"
	job.Results = resultList
	job.CompletedAt = &now

	s.broadcastProgress(job.ID, "", "completed", 100, "")
	log.Printf("[%s] ✓ Все качества успешно обработаны и загружены", job.ID)
}

func (s *Server) processQualityHLS(job *Job, quality VideoQuality, inputPath, tempDir string, duration float64) (*pb.ProcessedQuality, error) {
	progress := job.Progress[quality.Name]

	hlsDir := filepath.Join(tempDir, quality.Name)
	if err := os.MkdirAll(hlsDir, 0755); err != nil {
		return nil, fmt.Errorf("не удалось создать HLS директорию: %v", err)
	}

	playlistPath := filepath.Join(hlsDir, "playlist.m3u8")

	args := []string{
		"-i", inputPath,
		"-vf", fmt.Sprintf("scale=%d:%d:flags=lanczos", quality.Width, quality.Height),
		"-c:v", quality.Codec,
		"-b:v", quality.Bitrate,
		"-maxrate", quality.Bitrate,
		"-bufsize", "2M",
		"-c:a", "aac",
		"-b:a", quality.AudioRate,
		"-ac", "2",
		"-ar", "48000",
		"-f", "hls",
		"-hls_time", "6",
		"-hls_playlist_type", "vod",
		"-hls_segment_type", "mpegts",
		"-hls_segment_filename", filepath.Join(hlsDir, "segment_%03d.ts"),
		"-max_muxing_queue_size", "1024",
		"-threads", "0",
		"-progress", "pipe:1",
		"-nostdin",
		"-hide_banner",
		"-loglevel", "warning",
		"-stats_period", "0.5",
		playlistPath,
	}

	cmd := exec.CommandContext(job.ctx, "ffmpeg", args...)

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("не удалось создать stdout pipe: %v", err)
	}

	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("не удалось создать stderr pipe: %v", err)
	}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("не удалось запустить ffmpeg: %v", err)
	}

	go func() {
		scanner := bufio.NewScanner(stderr)
		scanner.Buffer(make([]byte, 64*1024), 1024*1024)
		for scanner.Scan() {
		}
	}()

	done := make(chan error, 1)

	go func() {
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 64*1024), 1024*1024)

		timeRegex := regexp.MustCompile(`out_time_ms=(\d+)`)
		speedRegex := regexp.MustCompile(`speed=\s*(\S+)`)

		for scanner.Scan() {
			select {
			case <-job.ctx.Done():
				done <- context.Canceled
				return
			default:
			}

			line := scanner.Text()

			if matches := timeRegex.FindStringSubmatch(line); len(matches) > 1 {
				timeMicro, _ := strconv.ParseFloat(matches[1], 64)
				timeSeconds := timeMicro / 1000000.0
				percent := (timeSeconds / duration) * 100.0
				if percent > 100 {
					percent = 100
				}

				var speed string
				if speedMatches := speedRegex.FindStringSubmatch(line); len(speedMatches) > 1 {
					speed = speedMatches[1]
				}

				progress.mu.Lock()
				progress.Percent = percent
				progress.Speed = speed
				progress.LastUpdate = time.Now()
				progress.mu.Unlock()

				s.broadcastProgress(job.ID, quality.Name, "processing", percent, speed)
			}
		}

		done <- cmd.Wait()
	}()

	err = <-done

	if err != nil {
		if err == context.Canceled {
			return nil, fmt.Errorf("обработка отменена")
		}
		return nil, fmt.Errorf("ошибка FFmpeg: %v", err)
	}

	progress.mu.Lock()
	progress.Percent = 100.0
	progress.mu.Unlock()

	entries, err := os.ReadDir(hlsDir)
	if err != nil {
		return nil, fmt.Errorf("не удалось прочитать HLS директорию: %v", err)
	}

	var totalSize int64
	segmentCount := 0

	for _, entry := range entries {
		if !entry.IsDir() {
			filePath := filepath.Join(hlsDir, entry.Name())
			s3Key := buildS3Key(s.config.S3PathPrefix, job.MovieId, quality.Name, entry.Name())

			if err := s.uploadToS3(filePath, s3Key); err != nil {
				return nil, fmt.Errorf("не удалось загрузить %s в S3: %v", entry.Name(), err)
			}

			info, _ := entry.Info()
			totalSize += info.Size()

			if strings.HasSuffix(entry.Name(), ".ts") {
				segmentCount++
			}
		}
	}

	masterURL := fmt.Sprintf("%s/%s/%s", s.config.S3Endpoint, s.config.S3Bucket, buildS3Key(s.config.S3PathPrefix, job.MovieId, "master.m3u8"))
	playlistURL := fmt.Sprintf("%s/%s/%s", s.config.S3Endpoint, s.config.S3Bucket, buildS3Key(s.config.S3PathPrefix, job.MovieId, quality.Name, "playlist.m3u8"))

	return &pb.ProcessedQuality{
		Quality:        quality.Name,
		HlsMasterUrl:   masterURL,
		HlsPlaylistUrl: playlistURL,
		TotalSize:      totalSize,
		SegmentCount:   int32(segmentCount),
	}, nil
}

func (s *Server) createMasterPlaylist(job *Job, results []*pb.ProcessedQuality, tempDir string) error {
	masterPath := filepath.Join(tempDir, "master.m3u8")
	file, err := os.Create(masterPath)
	if err != nil {
		return err
	}
	defer file.Close()

	file.WriteString("#EXTM3U\n")
	file.WriteString("#EXT-X-VERSION:3\n\n")

	bandwidthMap := map[string]int{
		"2160p": 15000000,
		"1080p": 5000000,
		"720p":  2800000,
		"480p":  1400000,
		"360p":  800000,
	}

	for _, result := range results {
		quality := qualities[result.Quality]
		bandwidth := bandwidthMap[result.Quality]

		file.WriteString(fmt.Sprintf("#EXT-X-STREAM-INF:BANDWIDTH=%d,RESOLUTION=%dx%d\n", bandwidth, quality.Width, quality.Height))
		file.WriteString(fmt.Sprintf("%s/playlist.m3u8\n\n", result.Quality))
	}

	s3Key := buildS3Key(s.config.S3PathPrefix, job.MovieId, "master.m3u8")
	return s.uploadToS3(masterPath, s3Key)
}

func (s *Server) downloadFile(filepath, url string) error {
	resp, err := http.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	out, err := os.Create(filepath)
	if err != nil {
		return err
	}
	defer out.Close()

	_, err = io.Copy(out, resp.Body)
	return err
}

func (s *Server) downloadFromS3(filepath, s3Key string) error {
	input := &s3.GetObjectInput{
		Bucket: aws.String(s.config.S3Bucket),
		Key:    aws.String(s3Key),
	}

	result, err := s.s3Client.GetObject(input)
	if err != nil {
		return err
	}
	defer result.Body.Close()

	out, err := os.Create(filepath)
	if err != nil {
		return err
	}
	defer out.Close()

	_, err = io.Copy(out, result.Body)
	return err
}

func (s *Server) uploadToS3(filepath, s3Key string) error {
	file, err := os.Open(filepath)
	if err != nil {
		return err
	}
	defer file.Close()

	fileInfo, err := file.Stat()
	if err != nil {
		return err
	}

	contentType := "application/vnd.apple.mpegurl"
	if strings.HasSuffix(filepath, ".ts") {
		contentType = "video/mp2t"
	}

	input := &s3.PutObjectInput{
		Bucket:        aws.String(s.config.S3Bucket),
		Key:           aws.String(s3Key),
		Body:          file,
		ContentLength: aws.Int64(fileInfo.Size()),
		ContentType:   aws.String(contentType),
		CacheControl:  aws.String("public, max-age=31536000"),
	}

	_, err = s.s3Client.PutObject(input)
	return err
}

func (s *Server) getDuration(inputPath string) (float64, error) {
	cmd := exec.Command("ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "default=noprint_wrappers=1:nokey=1", inputPath)
	output, err := cmd.Output()
	if err != nil {
		return 0, err
	}

	duration, err := strconv.ParseFloat(strings.TrimSpace(string(output)), 64)
	if err != nil {
		return 0, err
	}

	return duration, nil
}

func (s *Server) failJob(job *Job, errMsg string) {
	now := time.Now()
	job.Status = "failed"
	job.Error = errMsg
	job.CompletedAt = &now
	s.broadcastProgress(job.ID, "", "failed", 0, "")
	log.Printf("[%s] ✗ Ошибка: %s", job.ID, errMsg)
}

func main() {
	err := godotenv.Load()
	if err != nil {
		log.Fatal("Error loading .env file")
	}

	config := &Config{
		S3Endpoint:   getEnv("S3_ENDPOINT", "http://localhost:9000"),
		S3Region:     getEnv("S3_REGION", "us-east-1"),
		S3Bucket:     getEnv("S3_BUCKET", "videos"),
		S3AccessKey:  getEnv("S3_ACCESS_KEY", "minioadmin"),
		S3SecretKey:  getEnv("S3_SECRET_KEY", "minioadmin"),
		S3PathPrefix: getEnv("S3_PATH_PREFIX", "movies"),
		MaxWorkers:   getEnvInt("MAX_WORKERS", 3),
		GRPCPort:     getEnv("GRPC_PORT", "50051"),
		TempDir:      getEnv("TEMP_DIR", "./temp"),
	}

	if err := os.MkdirAll(config.TempDir, 0755); err != nil && !os.IsExist(err) {
		log.Fatalf("Не удалось создать temp директорию: %v", err)
	}

	server, err := NewServer(config)
	if err != nil {
		log.Fatalf("Не удалось создать сервер: %v", err)
	}

	lis, err := net.Listen("tcp", ":"+config.GRPCPort)
	if err != nil {
		log.Fatalf("Не удалось запустить listener: %v", err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterVideoProcessorServer(grpcServer, server)

	log.Printf("gRPC сервер запущен на порту %s", config.GRPCPort)
	log.Printf("S3 Endpoint: %s", config.S3Endpoint)
	log.Printf("S3 Bucket: %s", config.S3Bucket)
	log.Printf("Max Workers: %d", config.MaxWorkers)

	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Ошибка запуска сервера: %v", err)
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getEnvInt(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if intValue, err := strconv.Atoi(value); err == nil {
			return intValue
		}
	}
	return defaultValue
}
