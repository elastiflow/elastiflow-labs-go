package flowlogconnector

type fieldType int

const (
	fieldTypeString fieldType = iota
	fieldTypeInt
)

type fieldDef struct {
	key string
	typ fieldType
}

var fieldMapping = map[string]fieldDef{
	"srcaddr":  {key: "source.address", typ: fieldTypeString},
	"dstaddr":  {key: "destination.address", typ: fieldTypeString},
	"srcport":  {key: "source.port", typ: fieldTypeInt},
	"dstport":  {key: "destination.port", typ: fieldTypeInt},
	"protocol": {key: "network.transport", typ: fieldTypeString},
	"packets":  {key: "flow.packets.delta", typ: fieldTypeInt},
	"bytes":    {key: "flow.bytes.delta", typ: fieldTypeInt},
	"action":   {key: "flow.forwarding.status.name", typ: fieldTypeString},

	"version":    {key: "flow.export.version", typ: fieldTypeInt},
	"account-id": {key: "aws.account.id", typ: fieldTypeString},
	"log-status": {key: "aws.vpc.log.status", typ: fieldTypeString},

	"interface-id": {key: "network.interface.name", typ: fieldTypeString},
	"vpc-id":       {key: "aws.vpc.id", typ: fieldTypeString},
	"subnet-id":    {key: "aws.subnet.id", typ: fieldTypeString},
	"instance-id":  {key: "aws.instance.id", typ: fieldTypeString},
	"region":       {key: "aws.region", typ: fieldTypeString},
	"az-id":        {key: "aws.az.id", typ: fieldTypeString},

	"type":                {key: "aws.traffic_type.name", typ: fieldTypeString},
	"tcp-flags":           {key: "flow.tcp.flags.bits", typ: fieldTypeInt},
	"pkt-srcaddr":         {key: "source.nat.ip.addr", typ: fieldTypeString},
	"pkt-dstaddr":         {key: "destination.nat.ip.addr", typ: fieldTypeString},
	"pkt-src-aws-service": {key: "source.aws.service", typ: fieldTypeString},
	"pkt-dst-aws-service": {key: "destination.aws.service", typ: fieldTypeString},
	"traffic-path":        {key: "aws.traffic_path.id", typ: fieldTypeInt},
	"flow-direction":      {key: "flow.direction", typ: fieldTypeString},
	"reject-reason":       {key: "flow.forwarding.reason.name", typ: fieldTypeString},

	"sublocation-type": {key: "aws.subloc.type", typ: fieldTypeString},
	"sublocation-id":   {key: "aws.subloc.id", typ: fieldTypeString},

	"resource-type":          {key: "aws.resource_type.name", typ: fieldTypeString},
	"tgw-id":                 {key: "aws.tgw.id", typ: fieldTypeString},
	"tgw-attachment-id":      {key: "aws.tgw.attachment.id", typ: fieldTypeString},
	"tgw-src-vpc-account-id": {key: "aws.tgw.src.vpc.account.id", typ: fieldTypeString},
	"tgw-dst-vpc-account-id": {key: "aws.tgw.dst.vpc.account.id", typ: fieldTypeString},
	"tgw-src-vpc-id":         {key: "aws.tgw.src.vpc.id", typ: fieldTypeString},
	"tgw-dst-vpc-id":         {key: "aws.tgw.dst.vpc.id", typ: fieldTypeString},
	"tgw-src-subnet-id":      {key: "aws.tgw.src.subnet.id", typ: fieldTypeString},
	"tgw-dst-subnet-id":      {key: "aws.tgw.dst.subnet.id", typ: fieldTypeString},
	"tgw-src-eni":            {key: "aws.tgw.src.eni.id", typ: fieldTypeString},
	"tgw-dst-eni":            {key: "aws.tgw.dst.eni.id", typ: fieldTypeString},
	"tgw-src-az-id":          {key: "aws.tgw.src.az.id", typ: fieldTypeString},
	"tgw-dst-az-id":          {key: "aws.tgw.dst.az.id", typ: fieldTypeString},
	"tgw-pair-attachment-id": {key: "aws.tgw.pair.attachment.id", typ: fieldTypeString},

	"packets-lost-no-route":     {key: "flow.packets_lost_no_route", typ: fieldTypeInt},
	"packets-lost-blackhole":    {key: "flow.packets_lost_blackhole", typ: fieldTypeInt},
	"packets-lost-mtu-exceeded": {key: "flow.packets_lost_mtu_exceed", typ: fieldTypeInt},
	"packets-lost-ttl-expired":  {key: "flow.packets_lost_ttl_expire", typ: fieldTypeInt},

	"ecs-cluster-arn":            {key: "aws.ecs.cluster.arn", typ: fieldTypeString},
	"ecs-cluster-name":           {key: "aws.ecs.cluster.name", typ: fieldTypeString},
	"ecs-container-id":           {key: "aws.ecs.container.id", typ: fieldTypeString},
	"ecs-container-instance-arn": {key: "aws.ecs.container.instance.arn", typ: fieldTypeString},
	"ecs-container-instance-id":  {key: "aws.ecs.container.instance.id", typ: fieldTypeString},
	"ecs-second-container-id":    {key: "aws.ecs.second_container.id", typ: fieldTypeString},
	"ecs-task-arn":               {key: "aws.ecs.task.arn", typ: fieldTypeString},
	"ecs-task-id":                {key: "aws.ecs.task.id", typ: fieldTypeString},
}

var ianaProtoName = map[string]string{
	"1":   "icmp",
	"6":   "tcp",
	"17":  "udp",
	"47":  "gre",
	"50":  "esp",
	"58":  "icmpv6",
	"132": "sctp",
}
