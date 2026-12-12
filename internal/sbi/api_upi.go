package sbi

import (
	"net/http"

	"github.com/gin-gonic/gin"

	smf_context "github.com/free5gc/smf/internal/context"
	"github.com/free5gc/smf/pkg/factory"
	"github.com/free5gc/util/metrics/sbi"
)

func (s *Server) getUPIRoutes() []Route {
	return []Route{
		{Name: "SetUPFDrain", Method: http.MethodPut, Pattern: "/upNodesLinks/:upNodeRef/drain", APIFunc: s.SetUPFDrain},
		{
			Name:    "Index",
			Method:  http.MethodGet,
			Pattern: "/",
			APIFunc: func(c *gin.Context) {
				c.JSON(http.StatusOK, gin.H{"status": "Service Available"})
			},
		},
		{
			Name:    "GetUpNodesLinks",
			Method:  http.MethodGet,
			Pattern: "/upNodesLinks",
			APIFunc: s.GetUpNodesLinks,
		},
		{
			Name:    "AddUpNodesLinks",
			Method:  http.MethodPost,
			Pattern: "/upNodesLinks",
			APIFunc: s.PostUpNodesLinks,
		},
		{
			Name:    "DeleteUpNodeLink",
			Method:  http.MethodDelete,
			Pattern: "/upNodesLinks/:upNodeRef",
			APIFunc: s.DeleteUpNodeLink,
		},
	}
}

func (s *Server) GetUpNodesLinks(c *gin.Context) {
	upi := smf_context.GetSelf().UserPlaneInformation
	upi.Mu.RLock()
	defer upi.Mu.RUnlock()

	nodes := upi.UpNodesToConfiguration()
	links := upi.LinksToConfiguration()

	json := &factory.UserPlaneInformation{
		UPNodes: nodes,
		Links:   links,
	}

	c.JSON(http.StatusOK, json)
}

func (s *Server) PostUpNodesLinks(c *gin.Context) {
	upi := smf_context.GetSelf().UserPlaneInformation
	upi.Mu.Lock()
	defer upi.Mu.Unlock()

	var json factory.UserPlaneInformation
	if err := c.ShouldBindJSON(&json); err != nil {
		c.Set(sbi.IN_PB_DETAILS_CTX_STR, http.StatusText(int(http.StatusBadRequest)))
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	if err := upi.UpNodesFromConfiguration(&json); err != nil {
		c.Set(sbi.IN_PB_DETAILS_CTX_STR, http.StatusText(int(http.StatusBadRequest)))
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	upi.LinksFromConfiguration(&json)

	for _, upf := range upi.UPFs {
		// only associate new ones
		if err := upf.UPF.IsAssociated(); err != nil {
			go s.Processor().ToBeAssociatedWithUPF(smf_context.GetSelf().PfcpContext, upf.UPF)
		}
	}
	c.JSON(http.StatusOK, gin.H{"status": "OK"})
}

func (s *Server) DeleteUpNodeLink(c *gin.Context) {
	// current version does not allow node deletions when ulcl is enabled
	if smf_context.GetSelf().ULCLSupport {
		c.Set(sbi.IN_PB_DETAILS_CTX_STR, http.StatusText(int(http.StatusForbidden)))
		c.JSON(http.StatusForbidden, gin.H{})
	} else {
		upNodeRef := c.Params.ByName("upNodeRef")
		upi := smf_context.GetSelf().UserPlaneInformation
		upi.Mu.Lock()
		defer upi.Mu.Unlock()
		if upNode, ok := upi.UPNodes[upNodeRef]; ok {
			if upNode.Type == smf_context.UPNODE_UPF && upNode.UPF != nil {
				if len(upi.UPFs) <= 1 {
					c.JSON(http.StatusConflict, gin.H{"error": "at least one UPF must remain"})
					return
				}
				allocated, drained := upNode.UPF.DrainStatus()
				if !drained {
					c.JSON(http.StatusConflict, gin.H{"error": "UPF must be drained before deletion", "allocatedAddresses": allocated})
					return
				}
				upNode.UPF.Retire()
			}
			upi.UpNodeDelete(upNodeRef)
			c.JSON(http.StatusOK, gin.H{"status": "OK"})
		} else {
			statusCode := http.StatusNotFound
			c.Set(sbi.IN_PB_DETAILS_CTX_STR, http.StatusText(statusCode))
			c.JSON(statusCode, gin.H{})
		}
	}
}

func (s *Server) SetUPFDrain(c *gin.Context) {
	if smf_context.GetSelf().ULCLSupport {
		c.JSON(http.StatusConflict, gin.H{"error": "UPF drain does not yet support ULCL"})
		return
	}
	var request struct {
		Draining *bool `json:"draining"`
	}
	if err := c.ShouldBindJSON(&request); err != nil || request.Draining == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "draining boolean is required"})
		return
	}
	upi := smf_context.GetUserPlaneInformation()
	upi.Mu.Lock()
	defer upi.Mu.Unlock()
	node := upi.UPFs[c.Param("upNodeRef")]
	if node == nil || node.UPF == nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "UPF not found"})
		return
	}
	node.UPF.SetDraining(*request.Draining)
	allocated, drained := node.UPF.DrainStatus()
	c.JSON(http.StatusOK, gin.H{"draining": node.UPF.IsDraining(), "allocatedAddresses": allocated, "drained": drained})
}
