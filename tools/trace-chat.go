// Run from the dating-backend Go workspace with a conversation ID and client message ID.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"sort"
	"time"

	common "github.com/99xiangqin/dating-shared/gen/dating/common/v1"
	interaction "github.com/99xiangqin/dating-shared/gen/dating/interaction/v1"
	"github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/proto"
)

const broker = "127.0.0.1:19092"

func scan(topic, key string, window int64, match func([]byte) string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	metadata, err := kafka.DialContext(ctx, "tcp", broker)
	if err != nil {
		return err
	}
	metadata.SetDeadline(time.Now().Add(8 * time.Second))
	parts, err := metadata.ReadPartitions(topic)
	metadata.Close()
	if err != nil {
		return err
	}
	var ids []int
	for _, part := range parts {
		if part.Topic == topic {
			ids = append(ids, part.ID)
		}
	}
	if len(ids) == 0 {
		return fmt.Errorf("no partitions for %s", topic)
	}
	sort.Ints(ids)
	partition := new(kafka.Hash).Balance(kafka.Message{Key: []byte(key)}, ids...)
	leader, err := kafka.DefaultDialer.DialLeader(ctx, "tcp", broker, topic, partition)
	if err != nil {
		return err
	}
	leader.SetDeadline(time.Now().Add(8 * time.Second))
	low, end, err := leader.ReadOffsets()
	leader.Close()
	if err != nil {
		return err
	}
	start := max(low, end-window)
	fmt.Printf("%s  partition=%d  range=[%d,%d)\n", topic, partition, start, end)
	if start == end {
		fmt.Println("  empty partition")
		return nil
	}
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: []string{broker}, Topic: topic, Partition: partition, MinBytes: 1, MaxBytes: 4 << 20, MaxWait: 100 * time.Millisecond, OffsetOutOfRangeError: true})
	defer reader.Close()
	if err := reader.SetOffset(start); err != nil {
		return err
	}
	found := 0
	for {
		record, err := reader.ReadMessage(ctx)
		if err != nil {
			return err
		}
		if record.Offset >= end {
			break
		}
		if string(record.Key) == key {
			if label := match(record.Value); label != "" {
				fmt.Printf("  offset=%d utc=%s %s\n", record.Offset, record.Time.UTC().Format(time.RFC3339Nano), label)
				if topic == "dating.chat.inbox.v1" {
					fmt.Printf("    owner=%s delivery_sequence=%d\n", key, record.Offset+1)
				}
				found++
			}
		}
		if record.Offset+1 >= end {
			break
		}
	}
	if found == 0 {
		fmt.Println("  no match in scanned window")
	}
	return nil
}

func main() {
	conversation := flag.String("conversation", "", "conversationId")
	client := flag.String("client", "", "clientMessageId")
	sender := flag.String("sender", "", "optional senderUserId to distinguish IDs reused by peers")
	window := flag.Int64("scan", 2000, "maximum recent offsets per relevant partition")
	flag.Parse()
	if *conversation == "" || *client == "" || *window < 1 {
		flag.Usage()
		os.Exit(2)
	}
	var accepted = map[string]*interaction.ChatAccepted{}
	if err := scan("dating.chat.commands.v1", *conversation, *window, func(raw []byte) string {
		var cmd interaction.ChatCommand
		if proto.Unmarshal(raw, &cmd) != nil || cmd.GetRequest().GetClientMessageId() != *client || (*sender != "" && cmd.GetActorId() != *sender) {
			return ""
		}
		return fmt.Sprintf("command actor=%s clientMessageId=%s", cmd.GetActorId(), *client)
	}); err != nil {
		log.Fatal(err)
	}
	if err := scan("dating.chat.accepted.v1", *conversation, *window, func(raw []byte) string {
		var event interaction.ChatAccepted
		if proto.Unmarshal(raw, &event) != nil {
			return ""
		}
		m := event.GetMessage()
		if m.GetClientMessageId() != *client || (*sender != "" && m.GetSenderUserId() != *sender) {
			return ""
		}
		accepted[m.GetMessageId()] = &event
		return fmt.Sprintf("accepted messageId=%s sequence=%d sender=%s", m.GetMessageId(), m.GetSequence(), m.GetSenderUserId())
	}); err != nil {
		log.Fatal(err)
	}
	for id, event := range accepted {
		for _, owner := range []string{event.GetFirstUserId(), event.GetSecondUserId()} {
			if err := scan("dating.chat.inbox.v1", owner, *window, func(raw []byte) string {
				var m common.ChatMessage
				if proto.Unmarshal(raw, &m) != nil || m.GetMessageId() != id {
					return ""
				}
				return fmt.Sprintf("inbox messageId=%s", id)
			}); err != nil {
				log.Fatal(err)
			}
		}
	}
}
