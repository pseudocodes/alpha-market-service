package collector

import (
	"sync"

	"github.com/pseudocodes/go2ctp/thost"
	"github.com/yutiansut/alpha-market-service/pkg/logger"
)

// CTPEventHandler defines callbacks for CTP lifecycle events.
// The Collector sets these to control login/subscription flow explicitly.
type CTPEventHandler struct {
	OnConnected    func()
	OnDisconnected func(reason int)
	OnLoginSuccess func(tradingDay string)
	OnLoginFailed  func(errorID int, errorMsg string)
}

// mdSpi implements thost.MdSpi for CTP market data callbacks.
// It does NOT auto-login or auto-subscribe; instead it delegates to
// CTPEventHandler so the Collector controls the flow explicitly.
type mdSpi struct {
	collector *Collector
	handler   CTPEventHandler
	mu        sync.RWMutex
}

func newMdSpi(c *Collector, handler CTPEventHandler) *mdSpi {
	return &mdSpi{collector: c, handler: handler}
}

func (s *mdSpi) OnFrontConnected() {
	logger.L.Info("CTP front connected")
	s.mu.RLock()
	h := s.handler.OnConnected
	s.mu.RUnlock()
	if h != nil {
		h()
	}
}

func (s *mdSpi) OnFrontDisconnected(nReason int) {
	logger.L.Warnf("CTP front disconnected, reason: 0x%x", nReason)
	s.mu.RLock()
	h := s.handler.OnDisconnected
	s.mu.RUnlock()
	if h != nil {
		h(nReason)
	}
}

func (s *mdSpi) OnRspUserLogin(pRspUserLogin *thost.CThostFtdcRspUserLoginField,
	pRspInfo *thost.CThostFtdcRspInfoField, nRequestID int, bIsLast bool) {

	if pRspInfo != nil && pRspInfo.ErrorID != 0 {
		errMsg := bytesToString(pRspInfo.ErrorMsg[:])
		logger.L.Errorf("CTP login failed: [%d] %s", pRspInfo.ErrorID, errMsg)
		s.mu.RLock()
		h := s.handler.OnLoginFailed
		s.mu.RUnlock()
		if h != nil {
			h(int(pRspInfo.ErrorID), errMsg)
		}
		return
	}

	tradingDay := ""
	if pRspUserLogin != nil {
		tradingDay = bytesToString(pRspUserLogin.TradingDay[:])
	}
	logger.L.Infof("CTP login success, trading day: %s", tradingDay)

	s.mu.RLock()
	h := s.handler.OnLoginSuccess
	s.mu.RUnlock()
	if h != nil {
		h(tradingDay)
	}
}

func (s *mdSpi) OnRspSubMarketData(pSpecificInstrument *thost.CThostFtdcSpecificInstrumentField,
	pRspInfo *thost.CThostFtdcRspInfoField, nRequestID int, bIsLast bool) {
	if pSpecificInstrument != nil {
		inst := bytesToString(pSpecificInstrument.InstrumentID[:])
		logger.L.Infof("CTP subscribed: %s", inst)
	}
}

func (s *mdSpi) OnRspUnSubMarketData(pSpecificInstrument *thost.CThostFtdcSpecificInstrumentField,
	pRspInfo *thost.CThostFtdcRspInfoField, nRequestID int, bIsLast bool) {
	if pSpecificInstrument != nil {
		inst := bytesToString(pSpecificInstrument.InstrumentID[:])
		logger.L.Infof("CTP unsubscribed: %s", inst)
	}
}

func (s *mdSpi) OnRtnDepthMarketData(pDepthMarketData *thost.CThostFtdcDepthMarketDataField) {
	if pDepthMarketData == nil {
		return
	}
	select {
	case s.collector.rawTickCh <- pDepthMarketData:
	default:
		logger.L.Warn("rawTickCh full, dropping tick")
	}
}

func (s *mdSpi) OnRspUserLogout(*thost.CThostFtdcUserLogoutField, *thost.CThostFtdcRspInfoField, int, bool) {
}
func (s *mdSpi) OnRspError(*thost.CThostFtdcRspInfoField, int, bool) {}
func (s *mdSpi) OnHeartBeatWarning(int)                               {}
func (s *mdSpi) OnRspQryMulticastInstrument(*thost.CThostFtdcMulticastInstrumentField, *thost.CThostFtdcRspInfoField, int, bool) {
}
func (s *mdSpi) OnRspSubForQuoteRsp(*thost.CThostFtdcSpecificInstrumentField, *thost.CThostFtdcRspInfoField, int, bool) {
}
func (s *mdSpi) OnRspUnSubForQuoteRsp(*thost.CThostFtdcSpecificInstrumentField, *thost.CThostFtdcRspInfoField, int, bool) {
}
func (s *mdSpi) OnRtnForQuoteRsp(*thost.CThostFtdcForQuoteRspField) {}
