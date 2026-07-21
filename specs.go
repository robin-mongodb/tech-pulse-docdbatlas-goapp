package main

import (
	"context"
	"fmt"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
)

type HostSpec struct {
	Label         string  // "DocumentDB" or "Atlas"
	Descriptor    string  // instance class (docdb) or OS (atlas)
	VCPUPerNode   int
	RAMGiBPerNode float64
	Source        string // "lookup" or "hostInfo"
	Note          string
}

// DocDB instance class → {vCPU, RAM GiB}
// Source: https://docs.aws.amazon.com/documentdb/latest/developerguide/db-instance-classes.html
// Update when AWS adds new classes.
var docdbSpecs = map[string]struct {
	VCPU int
	RAM  float64
}{
	"db.t3.medium":    {2, 4},
	"db.t4g.medium":   {2, 4},
	"db.r5.large":     {2, 16},
	"db.r5.xlarge":    {4, 32},
	"db.r5.2xlarge":   {8, 64},
	"db.r5.4xlarge":   {16, 128},
	"db.r5.8xlarge":   {32, 256},
	"db.r5.12xlarge":  {48, 384},
	"db.r5.16xlarge":  {64, 512},
	"db.r5.24xlarge":  {96, 768},
	"db.r6g.large":    {2, 16},
	"db.r6g.xlarge":   {4, 32},
	"db.r6g.2xlarge":  {8, 64},
	"db.r6g.4xlarge":  {16, 128},
	"db.r6g.8xlarge":  {32, 256},
	"db.r6g.12xlarge": {48, 384},
	"db.r6g.16xlarge": {64, 512},
	"db.r6i.large":    {2, 16},
	"db.r6i.xlarge":   {4, 32},
	"db.r6i.2xlarge":  {8, 64},
	"db.r6i.4xlarge":  {16, 128},
	"db.r6i.8xlarge":  {32, 256},
	"db.r6i.12xlarge": {48, 384},
	"db.r6i.16xlarge": {64, 512},
	"db.r6i.24xlarge": {96, 768},
	"db.r6i.32xlarge": {128, 1024},
}

func LookupDocDBSpec(class string) HostSpec {
	s := HostSpec{
		Label:      "DocumentDB",
		Descriptor: class,
		Source:     "lookup",
	}
	if v, ok := docdbSpecs[class]; ok {
		s.VCPUPerNode = v.VCPU
		s.RAMGiBPerNode = v.RAM
	} else {
		s.Note = fmt.Sprintf("unknown DocDB instance class %q; update docdbSpecs table", class)
	}
	return s
}

// FetchAtlasSpec runs hostInfo on Atlas. Requires the connecting user to have
// the 'clusterMonitor' role (default on M10+). Returns a HostSpec with vCPU/RAM
// per node. Node count comes from 'hello' hosts list.
func FetchAtlasSpec(ctx context.Context, client *mongo.Client) HostSpec {
	s := HostSpec{Label: "Atlas", Source: "hostInfo"}

	var hostInfo struct {
		System struct {
			NumCores  int `bson:"numCores"`
			MemSizeMB int `bson:"memSizeMB"`
		} `bson:"system"`
		OS struct {
			Name string `bson:"name"`
		} `bson:"os"`
	}
	if err := client.Database("admin").RunCommand(ctx, bson.D{{Key: "hostInfo", Value: 1}}).Decode(&hostInfo); err != nil {
		s.Note = fmt.Sprintf("hostInfo failed: %v", err)
		return s
	}
	s.VCPUPerNode = hostInfo.System.NumCores
	s.RAMGiBPerNode = float64(hostInfo.System.MemSizeMB) / 1024.0
	s.Descriptor = hostInfo.OS.Name
	return s
}

func PrintHostSpec(s HostSpec) {
	fmt.Printf("[%s host spec] descriptor=%s vCPU/node=%d RAM/node=%.1f GiB source=%s",
		s.Label, s.Descriptor, s.VCPUPerNode, s.RAMGiBPerNode, s.Source)
	if s.Note != "" {
		fmt.Printf(" note=%q", s.Note)
	}
	fmt.Println()
}
