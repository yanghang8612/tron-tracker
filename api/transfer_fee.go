package api

import (
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
)

func (s *Server) transferFee(c *gin.Context) {
	startDateStr := c.Query("start_date")
	startDate, err := time.Parse("060102", startDateStr)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "invalid start_date format",
		})
		return
	}

	daysStr := c.Query("days")
	days, err := strconv.Atoi(daysStr)
	if err != nil || days <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "invalid days parameter",
		})
		return
	}

	record, err := s.db.GetTransferFeeAverageByDateDays(startDate, days)
	if err != nil {
		s.logger.Errorf("query transfer fee failed: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "failed to query transfer fee statistics",
		})
		return
	}

	c.JSON(http.StatusOK, record)
}
