package server

import (
	"context"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/lifecycle"
)

const (
	ruleEnabled        = "Enabled"
	narPrefix          = "nar/"
	abortUploadsRuleID = "niks3-abort-incomplete-multipart-uploads"
	// Well above the GC's 6h failed-upload cutoff and any single push.
	defaultAbortIncompleteUploadsDays = 2
)

// abortsNARUploads reports whether r aborts incomplete multipart uploads of NARs.
func abortsNARUploads(r lifecycle.Rule, narKeyPrefix string) bool {
	if r.Status != ruleEnabled || r.AbortIncompleteMultipartUpload.DaysAfterInitiation <= 0 {
		return false
	}

	prefix := r.Prefix
	if !r.RuleFilter.IsNull() {
		prefix = r.RuleFilter.Prefix
		if prefix == "" {
			prefix = r.RuleFilter.And.Prefix
		}
	}

	// The rule covers NARs if its prefix is a prefix of `narKeyPrefix`.
	return strings.HasPrefix(narKeyPrefix, prefix)
}

// ensureAbortUploadsRule makes S3 abort multipart uploads niks3 lost track of,
// as a backstop for cleanupPendingClosures. It keeps the bucket's other rules
// and leaves an operator's own abort rule alone.
func (s *Service) ensureAbortUploadsRule(ctx context.Context) {
	narKeyPrefix := s.s3Key(narPrefix)
	ruleID := abortUploadsRuleID
	if s.S3Prefix != "" {
		ruleID += fmt.Sprintf("-%x", sha256.Sum256([]byte(s.S3Prefix)))
	}

	days := s.AbortIncompleteUploadsDays
	if days <= 0 {
		return
	}

	warn := func(msg string, err error) {
		slog.Warn(msg+"; incomplete uploads are only removed by niks3 gc. "+
			"Add an AbortIncompleteMultipartUpload lifecycle rule to the bucket, "+
			"or set --abort-incomplete-uploads-days=0 to silence this warning",
			"bucket", s.Bucket, "error", err)
	}

	cfg, err := s.MinioClient.GetBucketLifecycle(ctx, s.Bucket)
	if err != nil {
		if minio.ToErrorResponse(err).Code != "NoSuchLifecycleConfiguration" {
			warn("Cannot read the bucket lifecycle configuration", err)

			return
		}

		cfg = lifecycle.NewConfiguration()
	}

	for _, r := range cfg.Rules {
		if r.ID == ruleID {
			if int(r.AbortIncompleteMultipartUpload.DaysAfterInitiation) == days && abortsNARUploads(r, narKeyPrefix) {
				return
			}

			continue
		}

		if abortsNARUploads(r, narKeyPrefix) {
			return
		}
	}

	cfg.Rules = slices.DeleteFunc(cfg.Rules, func(r lifecycle.Rule) bool { return r.ID == ruleID })
	cfg.Rules = append(cfg.Rules, lifecycle.Rule{
		ID:         ruleID,
		Status:     ruleEnabled,
		RuleFilter: lifecycle.Filter{Prefix: narKeyPrefix},
		AbortIncompleteMultipartUpload: lifecycle.AbortIncompleteMultipartUpload{
			DaysAfterInitiation: lifecycle.ExpirationDays(days),
		},
	})

	if err := s.MinioClient.SetBucketLifecycle(ctx, s.Bucket, cfg); err != nil {
		warn("Cannot install the lifecycle rule that aborts incomplete uploads", err)

		return
	}

	slog.Info("Installed lifecycle rule aborting incomplete NAR uploads", "bucket", s.Bucket, "days", days)
}
