package notification_service

import (
	"context"
	"fmt"
	rabbit_mq "notification-service/message-queue/rabbit-mq"
	db2 "notification-service/notification-service/db"
)

func main() {
	dbUrl := ""
	db, err := db2.NewDatabase(dbUrl)
	if err != nil {
		fmt.Println(err)
		return
	}
	url := ""
	rc, err := rabbit_mq.NewRabbitConsumer(
		url,
		"notification",
		"",
		"notifier",
		"",
		1,
	)
	ctx := context.Background()
	s := NewService(rc, db)
	go s.ProcessTransaction(ctx)
	s.GracefulClose()
}
