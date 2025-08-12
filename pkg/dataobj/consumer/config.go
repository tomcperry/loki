package consumer

import (
	"flag"
	"time"

	"github.com/grafana/loki/v3/pkg/dataobj/consumer/logsobj"
	"github.com/grafana/loki/v3/pkg/dataobj/uploader"
)

type Config struct {
	logsobj.BuilderConfig
	UploaderConfig   uploader.Config `yaml:"uploader"`
	FlushTimeout     time.Duration   `yaml:"flush_timeout"`
	IdleFlushTimeout time.Duration   `yaml:"idle_flush_timeout"`
}

func (cfg *Config) Validate() error {
	if err := cfg.UploaderConfig.Validate(); err != nil {
		return err
	}
	return cfg.BuilderConfig.Validate()
}

func (cfg *Config) RegisterFlags(f *flag.FlagSet) {
	cfg.RegisterFlagsWithPrefix("dataobj-consumer.", f)
}

func (cfg *Config) RegisterFlagsWithPrefix(prefix string, f *flag.FlagSet) {
	cfg.BuilderConfig.RegisterFlagsWithPrefix(prefix, f)
	cfg.UploaderConfig.RegisterFlagsWithPrefix(prefix, f)

	f.DurationVar(&cfg.FlushTimeout, prefix+"flush-timeout", 60*time.Minute, "The amount of time to wait to reach the target object size.")
	f.DurationVar(&cfg.IdleFlushTimeout, prefix+"idle-flush-timeout", 60*time.Minute, "The amount of time that a builder must be idle for its object to be flushed.")
}
