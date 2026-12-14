package client

const (
	INHERITED_VOLUME_ANTI_AFFINITY_TYPE = "inheritedVolumeAntiAffinity"
)

type InheritedVolumeAntiAffinity struct {
	Resource `yaml:"-"`

	PendingInheritance bool `json:"pendingInheritance,omitempty" yaml:"pending_inheritance,omitempty"`

	Pod string `json:"pod,omitempty" yaml:"pod,omitempty"`

	PreferredTerms []VolumeAntiAffinityTerm `json:"preferredTerms,omitempty" yaml:"preferred_terms,omitempty"`

	RequiredTerms []VolumeAntiAffinityTerm `json:"requiredTerms,omitempty" yaml:"required_terms,omitempty"`
}

type InheritedVolumeAntiAffinityCollection struct {
	Collection
	Data   []InheritedVolumeAntiAffinity `json:"data,omitempty"`
	client *InheritedVolumeAntiAffinityClient
}

type InheritedVolumeAntiAffinityClient struct {
	rancherClient *RancherClient
}

type InheritedVolumeAntiAffinityOperations interface {
	List(opts *ListOpts) (*InheritedVolumeAntiAffinityCollection, error)
	Create(opts *InheritedVolumeAntiAffinity) (*InheritedVolumeAntiAffinity, error)
	Update(existing *InheritedVolumeAntiAffinity, updates interface{}) (*InheritedVolumeAntiAffinity, error)
	ById(id string) (*InheritedVolumeAntiAffinity, error)
	Delete(container *InheritedVolumeAntiAffinity) error
}

func newInheritedVolumeAntiAffinityClient(rancherClient *RancherClient) *InheritedVolumeAntiAffinityClient {
	return &InheritedVolumeAntiAffinityClient{
		rancherClient: rancherClient,
	}
}

func (c *InheritedVolumeAntiAffinityClient) Create(container *InheritedVolumeAntiAffinity) (*InheritedVolumeAntiAffinity, error) {
	resp := &InheritedVolumeAntiAffinity{}
	err := c.rancherClient.doCreate(INHERITED_VOLUME_ANTI_AFFINITY_TYPE, container, resp)
	return resp, err
}

func (c *InheritedVolumeAntiAffinityClient) Update(existing *InheritedVolumeAntiAffinity, updates interface{}) (*InheritedVolumeAntiAffinity, error) {
	resp := &InheritedVolumeAntiAffinity{}
	err := c.rancherClient.doUpdate(INHERITED_VOLUME_ANTI_AFFINITY_TYPE, &existing.Resource, updates, resp)
	return resp, err
}

func (c *InheritedVolumeAntiAffinityClient) List(opts *ListOpts) (*InheritedVolumeAntiAffinityCollection, error) {
	resp := &InheritedVolumeAntiAffinityCollection{}
	err := c.rancherClient.doList(INHERITED_VOLUME_ANTI_AFFINITY_TYPE, opts, resp)
	resp.client = c
	return resp, err
}

func (cc *InheritedVolumeAntiAffinityCollection) Next() (*InheritedVolumeAntiAffinityCollection, error) {
	if cc != nil && cc.Pagination != nil && cc.Pagination.Next != "" {
		resp := &InheritedVolumeAntiAffinityCollection{}
		err := cc.client.rancherClient.doNext(cc.Pagination.Next, resp)
		resp.client = cc.client
		return resp, err
	}
	return nil, nil
}

func (c *InheritedVolumeAntiAffinityClient) ById(id string) (*InheritedVolumeAntiAffinity, error) {
	resp := &InheritedVolumeAntiAffinity{}
	err := c.rancherClient.doById(INHERITED_VOLUME_ANTI_AFFINITY_TYPE, id, resp)
	if apiError, ok := err.(*ApiError); ok {
		if apiError.StatusCode == 404 {
			return nil, nil
		}
	}
	return resp, err
}

func (c *InheritedVolumeAntiAffinityClient) Delete(container *InheritedVolumeAntiAffinity) error {
	return c.rancherClient.doResourceDelete(INHERITED_VOLUME_ANTI_AFFINITY_TYPE, &container.Resource)
}
