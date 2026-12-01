// Package broker publishes retained messages on the MQTT 5 broker and
// delivers the messages of the subscribed topics.
package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"time"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/paho"
)

// Publisher publishes a retained message; an empty payload clears the
// retained message of the topic.
type Publisher interface {
	Publish(ctx context.Context, topic string, payload []byte) error
}

// Subscription is a topic filter and the function that receives each
// message on it, retained ones included; an empty payload is a cleared
// topic.
type Subscription struct {
	Filter  string
	Receive func(topic string, payload []byte)
}

// Client is a Publisher over a connection that reconnects by itself.
// Subscriptions are added before Connect.
type Client struct {
	server        *url.URL
	clientID      string
	subscriptions []Subscription
	willTopic     string
	manager       *autopaho.ConnectionManager
}

const (
	keepAliveSeconds = 20
	reconnectDelay   = 2 * time.Second
	firstErrorCode   = 0x80
)

// ErrRefused is the broker refusing the message, as it does for a payload
// outside the schema of the topic.
var ErrRefused = errors.New("refused by the broker")

// ErrNotConnected is a Publish before Connect.
var ErrNotConnected = errors.New("MQTT client not connected")

// New gives a Client not connected yet.
func New(server *url.URL, clientID string) *Client {
	return &Client{server: server, clientID: clientID, subscriptions: []Subscription{}}
}

// Subscribe adds a subscription, made on every connection up.
func (c *Client) Subscribe(subscription Subscription) {
	c.subscriptions = append(c.subscriptions, subscription)
}

// ClearOnDisconnect makes the broker clear the retained message of the
// topic as soon as the connection ends without a disconnection: the last
// will is an empty retained message, with no delay. Called before Connect.
func (c *Client) ClearOnDisconnect(topic string) {
	c.willTopic = topic
}

// Connect starts the connection; Publish fails while it is down.
func (c *Client) Connect(ctx context.Context) error {
	router := paho.NewStandardRouter()
	for _, subscription := range c.subscriptions {
		receive := subscription.Receive
		router.RegisterHandler(subscription.Filter, func(message *paho.Publish) {
			receive(message.Topic, message.Payload)
		})
	}
	config := autopaho.ClientConfig{
		ServerUrls:                    []*url.URL{c.server},
		KeepAlive:                     keepAliveSeconds,
		CleanStartOnInitialConnection: true,
		ReconnectBackoff:              func(int) time.Duration { return reconnectDelay },
		OnConnectionUp: func(manager *autopaho.ConnectionManager, _ *paho.Connack) {
			slog.Info("connected to the MQTT broker", "server", c.server.Host)
			subscribe(ctx, manager, c.subscriptions)
		},
		OnConnectError: func(err error) {
			slog.Error("MQTT connection failed", "server", c.server.Host, "error", err)
		},
		ClientConfig: paho.ClientConfig{
			ClientID: c.clientID,
			OnPublishReceived: []func(paho.PublishReceived) (bool, error){
				func(received paho.PublishReceived) (bool, error) {
					router.Route(received.Packet.Packet())
					return true, nil
				},
			},
		},
	}
	if c.willTopic != "" {
		config.WillMessage = &paho.WillMessage{Topic: c.willTopic, Payload: []byte{}, QoS: 1, Retain: true}
		config.WillProperties = &paho.WillProperties{}
	}
	manager, err := autopaho.NewConnection(ctx, config)
	if err != nil {
		return err
	}
	c.manager = manager
	return nil
}

// Publish sends with QoS 1 and retain; a reason code of error in the
// PUBACK gives ErrRefused.
func (c *Client) Publish(ctx context.Context, topic string, payload []byte) error {
	return c.publish(ctx, topic, payload, true)
}

// PublishEvent sends with QoS 1 and without retain, as Publish does
// otherwise.
func (c *Client) PublishEvent(ctx context.Context, topic string, payload []byte) error {
	return c.publish(ctx, topic, payload, false)
}

// AwaitConnection waits for the first connection.
func (c *Client) AwaitConnection(ctx context.Context) error {
	return c.manager.AwaitConnection(ctx)
}

// Disconnect ends the connection.
func (c *Client) Disconnect(ctx context.Context) error {
	return c.manager.Disconnect(ctx)
}

func (c *Client) publish(ctx context.Context, topic string, payload []byte, retain bool) error {
	if c.manager == nil {
		return ErrNotConnected
	}
	response, err := c.manager.Publish(ctx, &paho.Publish{
		QoS:     1,
		Retain:  retain,
		Topic:   topic,
		Payload: payload,
	})
	if response != nil && response.ReasonCode >= firstErrorCode {
		return fmt.Errorf("%w: reason code 0x%02x", ErrRefused, response.ReasonCode)
	}
	return err
}

// One subscription per filter, however many receivers it has. A failed
// subscription is logged: the messages of that filter are lost until the
// next connection.
func subscribe(ctx context.Context, manager *autopaho.ConnectionManager, subscriptions []Subscription) {
	if len(subscriptions) == 0 {
		return
	}
	options := []paho.SubscribeOptions{}
	filters := map[string]bool{}
	for _, subscription := range subscriptions {
		if filters[subscription.Filter] {
			continue
		}
		filters[subscription.Filter] = true
		options = append(options, paho.SubscribeOptions{Topic: subscription.Filter, QoS: 1})
	}
	acknowledgement, err := manager.Subscribe(ctx, &paho.Subscribe{Subscriptions: options})
	if err != nil {
		slog.Error("MQTT subscription failed", "error", err)
		return
	}
	for index, code := range acknowledgement.Reasons {
		if code >= firstErrorCode {
			slog.Error("MQTT subscription refused", "filter", options[index].Topic,
				"reasonCode", fmt.Sprintf("0x%02x", code))
		}
	}
}
