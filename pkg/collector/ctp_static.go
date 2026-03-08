//go:build ctp_static

package collector

import (
	"fmt"
	"os"

	"github.com/pseudocodes/go2ctp/ctp"
	"github.com/yutiansut/alpha-market-service/pkg/logger"
)

func (c *Collector) startCTPStatic() error {
	flowPath := c.cfg.CTP.FlowPath
	if flowPath == "" {
		flowPath = "./data/ctp_flow/"
	}
	if err := os.MkdirAll(flowPath, 0o755); err != nil {
		return fmt.Errorf("create ctp flow dir: %w", err)
	}

	logger.L.Infof("CTP static mode: flow=%s", flowPath)

	mdApi := ctp.CreateMdApi(
		ctp.MdFlowPath(flowPath),
		ctp.MdUsingUDP(false),
		ctp.MdMultiCast(false),
	)

	mdApi.RegisterSpi(c.spi)
	mdApi.RegisterFront(c.cfg.CTP.FrontAddr)
	mdApi.Init()

	c.mdApi = mdApi
	logger.L.Info("CTP MdApi (static) initialized, waiting for OnFrontConnected callback")
	return nil
}
