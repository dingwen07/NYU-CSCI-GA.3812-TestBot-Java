import com.rabbitmq.client.*;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.TimeoutException;
import java.util.logging.Logger;
import java.util.logging.Level;

public abstract class Communication extends Thread {
    private static final Logger logger = Logger.getLogger(Communication.class.getName());
    private List<String> marketEventSecurities;
    private List<String> securities;
    private String host;
    private String botId;
    private List<String> marketEventQueue;
    private volatile boolean terminate = false;
    private Connection connection;
    private Connection connection2;
    private Channel channel;
    private Channel channel2;
    private List<String> queueL1;
    private List<String> queueL2;
    private List<String> queueTrades;
    private String queueAcks;
    private String queueClearing;
    
    /**
     * Constructor for Communication
     * @param marketEventSecurities List of securities to listen to for market events
     * @param securities List of securities that can be traded
     * @param host RabbitMQ server host
     * @param botId Unique bot identifier
     */
    public Communication(List<String> marketEventSecurities, List<String> securities, 
                        String host, String botId) {
        this.marketEventSecurities = new ArrayList<>(marketEventSecurities);
        this.securities = new ArrayList<>(securities);
        this.host = host;
        this.botId = botId;
        this.marketEventQueue = Arrays.asList("L1", "L2", "L3", "L4", "L5");
        
        logger.info(String.format("Communication initialized for bot %s on host %s", botId, host));
        logger.info(String.format("Securities count: %d", securities.size()));
        
        try {
            setupConnections();
            setupQueues();
            setupExchangesAndBindings();
        } catch (Exception e) {
            logger.log(Level.SEVERE, "Failed to initialize communication", e);
            throw new RuntimeException("Failed to initialize communication", e);
        }
    }
    
    private void setupConnections() throws IOException, TimeoutException {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(host);
        factory.setRequestedHeartbeat(1200);
        connection = factory.newConnection();
        channel = connection.createChannel();
        connection2 = factory.newConnection();
        channel2 = connection2.createChannel();
        
        logger.info("RabbitMQ connections established");
    }
    
    private void setupQueues() throws IOException {
        queueL1 = new ArrayList<>();
        queueL2 = new ArrayList<>();
        queueTrades = new ArrayList<>();
        for (int i = 0; i < marketEventSecurities.size(); i++) {
            AMQP.Queue.DeclareOk result = channel.queueDeclare("", false, true, true, null);
            queueL1.add(result.getQueue());
        }
        for (int i = 0; i < marketEventSecurities.size(); i++) {
            AMQP.Queue.DeclareOk result = channel.queueDeclare("", false, true, true, null);
            queueL2.add(result.getQueue());
        }
        for (int i = 0; i < securities.size(); i++) {
            AMQP.Queue.DeclareOk result = channel.queueDeclare("", false, true, true, null);
            queueTrades.add(result.getQueue());
        }
        AMQP.Queue.DeclareOk ackResult = channel.queueDeclare("", false, true, true, null);
        queueAcks = ackResult.getQueue();
        AMQP.Queue.DeclareOk clearingResult = channel.queueDeclare("", false, true, true, null);
        queueClearing = clearingResult.getQueue();
        logger.info("Message queues declared");
    }
    
    private void setupExchangesAndBindings() throws IOException {
        subscribeToL1();
        subscribeToL2();
        subscribeToTrades();
        subscribeToAcks();
        subscribeToClearing();
        setUpPublishExchange();
        logger.info("Exchanges and bindings set up");
    }
    
    private void subscribeToL1() throws IOException {
        channel.exchangeDeclare("L1", "direct");
        
        for (int i = 0; i < marketEventSecurities.size(); i++) {
            String security = marketEventSecurities.get(i);
            String queue = queueL1.get(i);
            
            channel.queueBind(queue, "L1", security);
            
            DeliverCallback deliverCallback = (consumerTag, delivery) -> {
                if (terminate) {
                    try {
                        channel.basicCancel(consumerTag);
                    } catch (IOException e) {
                        logger.log(Level.WARNING, "Error cancelling consumer", e);
                    }
                    return;
                }
                onReceiveL1(delivery.getBody());
            };          
            channel.basicConsume(queue, true, deliverCallback, consumerTag -> {});
        }
    }
    
    private void subscribeToL2() throws IOException {
        channel.exchangeDeclare("L2", "direct");
        
        for (int i = 0; i < marketEventSecurities.size(); i++) {
            String security = marketEventSecurities.get(i);
            String queue = queueL2.get(i);
            
            channel.queueBind(queue, "L2", security);
            
            DeliverCallback deliverCallback = (consumerTag, delivery) -> {
                if (terminate) {
                    try {
                        channel.basicCancel(consumerTag);
                    } catch (IOException e) {
                        logger.log(Level.WARNING, "Error cancelling consumer", e);
                    }
                    return;
                }
                onReceiveL2(delivery.getBody());
            };
            channel.basicConsume(queue, true, deliverCallback, consumerTag -> {});
        }
    }
    
    private void subscribeToTrades() throws IOException {
        channel.exchangeDeclare("trade_data", "direct");
        
        for (int i = 0; i < securities.size(); i++) {
            String security = securities.get(i);
            String queue = queueTrades.get(i);
            
            channel.queueBind(queue, "trade_data", security);
            
            DeliverCallback deliverCallback = (consumerTag, delivery) -> {
                if (terminate) {
                    try {
                        channel.basicCancel(consumerTag);
                    } catch (IOException e) {
                        logger.log(Level.WARNING, "Error cancelling consumer", e);
                    }
                    return;
                }
                onReceiveTrade(delivery.getBody());
            };
            
            channel.basicConsume(queue, true, deliverCallback, consumerTag -> {});
        }
    }
    
    private void subscribeToAcks() throws IOException {
        channel.exchangeDeclare("ACK", "direct");
        channel.queueBind(queueAcks, "ACK", botId);
        
        DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            if (terminate) {
                try {
                    channel.basicCancel(consumerTag);
                } catch (IOException e) {
                    logger.log(Level.WARNING, "Error cancelling consumer", e);
                }
                return;
            }
            onReceiveAck(delivery.getBody());
        };
        
        channel.basicConsume(queueAcks, true, deliverCallback, consumerTag -> {});
    }

    private void subscribeToClearing() throws IOException {
        channel.exchangeDeclare("Clearing", "direct");
        channel.queueBind(queueClearing, "Clearing", botId);
        
        DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            if (terminate) {
                try {
                    channel.basicCancel(consumerTag);
                } catch (IOException e) {
                    logger.log(Level.WARNING, "Error cancelling consumer", e);
                }
                return;
            }
            onReceiveClearing(delivery.getBody());
        };
        
        channel.basicConsume(queueClearing, true, deliverCallback, consumerTag -> {});
    }
    
    private void setUpPublishExchange() throws IOException {
        channel2.exchangeDeclare("orders_pb", "direct");
    }
    
    private byte[] parseOrder(Map<String, Object> order) {
        StringBuilder sb = new StringBuilder();
        sb.append(order.get("symb")).append("|");
        sb.append(order.get("price")).append("|");
        sb.append(order.get("origQty")).append("|");
        sb.append(order.get("orderNo")).append("|");
        sb.append(order.get("status")).append("|");
        sb.append(order.get("remainingQty")).append("|");
        sb.append(order.get("action")).append("|");
        sb.append(order.get("side")).append("|");
        sb.append(order.get("FOK")).append("|");
        sb.append(order.get("AON")).append("|");
        sb.append(order.get("strategy")).append("|");
        sb.append(botId);
        
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }
    
    protected boolean sendOrder(Map<String, Object> order) {
        try {
            logger.fine(String.format("Send a new order for action %s", order.get("side")));
            byte[] orderBytes = parseOrder(order);
            String routingKey = (String) order.get("symb");
            channel2.basicPublish("orders_pb", routingKey, null, orderBytes);
            logger.fine(String.format("Send order %s", order.get("orderNo")));
            
        } catch (IOException e) {
            logger.log(Level.SEVERE, "Failed to send order", e);
        }
        return true;
    }
    
    protected void cancelOrder(Map<String, Object> order) {
        try {
            order.put("action", "D");
            logger.fine(String.format("Cancel an order for action %s", order.get("side")));
            byte[] orderBytes = parseOrder(order);
            String routingKey = (String) order.get("symb");
            channel2.basicPublish("orders_pb", routingKey, null, orderBytes);
            logger.fine(String.format("Cancel order %s", order.get("orderNo")));
            
        } catch (IOException e) {
            logger.log(Level.SEVERE, "Failed to cancel order", e);
        }
    }
    
    @Override
    public void run() {
        logger.info(String.format("Subscription started on host (%s) for bot (%s)!", host, botId));
        kickoff();
    }

    public void kickoff() {
        logger.info(String.format("Consuming started on host (%s) for bot (%s)!", host, botId));
        try {
            while (!terminate && !Thread.currentThread().isInterrupted()) {
                Thread.sleep(1000);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.info("Communication thread interrupted");
        }
    }
    
    public void stopConsuming() {
        terminate = true;
        interrupt();
    }

    public void shutdown() {
        terminate = true;
        
        try {
            if (channel != null && channel.isOpen()) {
                channel.close();
            }
            if (channel2 != null && channel2.isOpen()) {
                channel2.close();
            }
            if (connection != null && connection.isOpen()) {
                connection.close();
            }
            if (connection2 != null && connection2.isOpen()) {
                connection2.close();
            }
            logger.info("Connection closed!");
            
        } catch (IOException | TimeoutException e) {
            logger.log(Level.WARNING, "Error during shutdown", e);
        }
    }

    protected void onReceiveL1(byte[] body) {
        // This bot currently doesn't react to L1 data
        // Just consume to prevent exchange accumulation
    }

    protected void onReceiveL2(byte[] body) {
        try {
            Test.L2Data l2Data = Test.L2Data.parseFrom(body);

            Map<String, Object> tob = new HashMap<>();
            tob.put("symb", l2Data.getSymb());
            tob.put("L1BidPrice", (double)l2Data.getL1BidPrice());
            tob.put("L1AskPrice", (double)l2Data.getL1AskPrice());
            tob.put("L1BidSize", (double)l2Data.getL1BidSize());
            tob.put("L1AskSize", (double)l2Data.getL1AskSize());
            tob.put("L2BidPrice", (double)l2Data.getL2BidPrice());
            tob.put("L2AskPrice", (double)l2Data.getL2AskPrice());
            tob.put("L2BidSize", (double)l2Data.getL2BidSize());
            tob.put("L2AskSize", (double)l2Data.getL2AskSize()); 
            tob.put("L3BidPrice", (double)l2Data.getL3BidPrice());
            tob.put("L3AskPrice", (double)l2Data.getL3AskPrice());
            tob.put("L3BidSize", (double)l2Data.getL3BidSize());
            tob.put("L3AskSize", (double)l2Data.getL3AskSize());
            tob.put("L4BidPrice", (double)l2Data.getL4BidPrice());
            tob.put("L4AskPrice", (double)l2Data.getL4AskPrice());
            tob.put("L4BidSize", (double)l2Data.getL4BidSize());
            tob.put("L4AskSize", (double)l2Data.getL4AskSize());
            tob.put("L5BidPrice", (double)l2Data.getL5BidPrice());
            tob.put("L5AskPrice", (double)l2Data.getL5AskPrice());
            tob.put("L5BidSize", (double)l2Data.getL5BidSize());
            tob.put("L5AskSize", (double)l2Data.getL5AskSize());
            
            logger.fine(String.format("Received level with security: %s, L1 Bid: %.2f, L1 Ask: %.2f", l2Data.getSymb(), l2Data.getL1BidPrice(), l2Data.getL1AskPrice()));
            
            callbackForLevels(tob);
        } catch (Exception e) {
            logger.warning("Failed to parse L2 protobuf: " + e.getMessage());
        }
    }
    
    protected void onReceiveTrade(byte[] body) {
        try {
            Test.TradeOrder tradeOrder = Test.TradeOrder.parseFrom(body);
            
            Map<String, Object> tradeObj = new HashMap<>();
            tradeObj.put("symbol", tradeOrder.getSymbol());
            tradeObj.put("tradePrice", (double)tradeOrder.getTradePrice());
            tradeObj.put("tradeSize", (double)tradeOrder.getTradeSize());
            tradeObj.put("buyOrderNo", (double)tradeOrder.getBuyOrderNo());
            tradeObj.put("sellOrderNo", (double)tradeOrder.getSellOrderNo());
            tradeObj.put("tradeNo", (double)tradeOrder.getTradeNo());
             
            callbackForTrades(tradeObj);
        } catch (Exception e) {
            logger.warning("Failed to parse trade protobuf: " + e.getMessage());
        }
    }
    
    protected void onReceiveAck(byte[] body) {
        try {
            Test.aM ack = Test.aM.parseFrom(body);
            
            Map<String, Object> aMobj = new HashMap<>();
            aMobj.put("strategy", ack.getStrategy());
            aMobj.put("internalOrderNo", ack.getInternalOrderNo());
            aMobj.put("symb", ack.getSymb());
            aMobj.put("orderNo", ack.getOrderNo());
            aMobj.put("action", ack.getAction());
            
            logger.info(String.format("Received ACK with security: %s from strategy %s", 
                    ack.getSymb(), ack.getStrategy()));
            
            callbackForAcks(aMobj);
        } catch (Exception e) {
            logger.warning("Failed to parse ACK protobuf: " + e.getMessage());
        }
    }
    
    protected void onReceiveClearing(byte[] body) {
        logger.fine("Received clearing");
        
        String data = new String(body, StandardCharsets.UTF_8);
        Map<String, Object> obj = parseClearingData(data);
        
        if (obj != null) {
            logger.fine(String.format("Received Clearing with listening security: %s", obj.get("symb")));
            callbackForClearing(obj);
        }
    }
    
    // Simplified parsing methods (would use Protocol Buffers in real implementation)
    
    // private Map<String, Object> parseL2Data(String data) {
    //     // Simplified parsing - in real implementation would use protobuf
    //     Map<String, Object> tob = new HashMap<>();
    //     // Parse the data and populate tob map
    //     // This is a placeholder implementation
    //     tob.put("symb", "UNKNOWN");
    //     tob.put("L1AskPrice", 0.0);
    //     tob.put("L1BidPrice", 0.0);
    //     tob.put("L1AskSize", 0.0);
    //     tob.put("L1BidSize", 0.0);
    //     return tob;
    // }
    
    // private Map<String, Object> parseTradeData(String data) {
    //     // Simplified parsing - in real implementation would use protobuf
    //     Map<String, Object> trade = new HashMap<>();
    //     // Parse the data and populate trade map
    //     trade.put("symbol", "UNKNOWN");
    //     trade.put("tradeSize", 0.0);
    //     trade.put("tradePrice", 0.0);
    //     trade.put("buyOrderNo", 0.0);
    //     trade.put("sellOrderNo", 0.0);
    //     trade.put("tradeNo", 0.0);
    //     return trade;
    // }
    
    // private Map<String, Object> parseAckData(String data) {
    //     // Simplified parsing - in real implementation would use protobuf
    //     Map<String, Object> ack = new HashMap<>();
    //     // Parse the data and populate ack map
    //     return ack;
    // }
    
    private Map<String, Object> parseClearingData(String data) {
        Map<String, Object> clearing = new HashMap<>();
        return clearing;
    }
    
    protected abstract void callbackForTrades(Map<String, Object> tradeObj);
    protected abstract void callbackForAcks(Map<String, Object> aMobj);
    protected abstract void callbackForLevels(Map<String, Object> tob);
    protected abstract void callbackForClearing(Map<String, Object> obj);
    
    public List<String> getMarketEventSecurities() { return marketEventSecurities; }
    public List<String> getSecurities() { return securities; }
    public String getHost() { return host; }
    public String getBotId() { return botId; }
    public List<String> getMarketEventQueue() { return marketEventQueue; }
}