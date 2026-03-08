//go:build !ctp_static

package collector

import (
	"fmt"

	"github.com/yutiansut/alpha-market-service/pkg/logger"
)

func (c *Collector) startCTPStatic() error {
	logger.L.Warn("CTP static mode not available — set ctp.lib_path for dynamic mode")
	return fmt.Errorf("static CTP mode requires build tag 'ctp_static'; set ctp.lib_path for dynamic mode")
}
