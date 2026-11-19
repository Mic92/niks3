package server

func (s *Service) s3Key(key string) string {
	if s.S3Prefix == "" {
		return key
	}

	return s.S3Prefix + "/" + key
}
