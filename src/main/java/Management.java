import java.io.File;
import java.io.FileWriter;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.logging.Logger;
import java.util.logging.Level;
import com.influxdb.client.InfluxDBClient;
import com.influxdb.client.InfluxDBClientFactory;
import com.influxdb.client.WriteApiBlocking;
import com.influxdb.client.domain.WritePrecision;
import com.influxdb.client.write.Point;
import java.time.Instant;

public class Management extends Communication {
    private static final Logger logger = Logger.getLogger(Management.class.getName());
    private static final Semaphore semaphore = new Semaphore(1);
    private final Map<String, Double> durationMap = Map.of(
        "GE", 0.25, "ZT", 1.8, "ZF", 4.5, "ZN", 8.0, 
        "TN", 9.0, "ZB", 20.0, "UB", 30.0
    );

    private final Map<String, Integer> valuePoint = Map.of(
        "GE", 25, "ZT", 2000, "ZF", 1000, "ZN", 1000,
        "TN", 1000, "ZB", 1000, "UB", 1000, "GC", 10
    );
    
    private double margin = 1.0;
    private String strategy;
    private double startingMoney;
    private double cashBalance;
    private double netWorth;
    private double inventoryValue = 0.0;
    private Map<String, Map<String, Map<String, Object>>> marketDict;
    private Map<String, Map<String, Map<String, Object>>> askTrend;
    private Map<String, Map<String, Map<String, Object>>> bidTrend;
    private Map<String, Double> midMarket;
    private Map<String, Double> inventory;
    private Map<String, Double> vwap;
    private Map<String, Double> tradedVolume;
    private Map<String, Map<String, Object>> latestLevelData;
    private int internalID = 0;
    private List<Map<Integer, Integer>> exIdsToInIds;
    private Map<Integer, Integer> inIdsToExIds = new ConcurrentHashMap<>();
    private Map<Integer, Map<String, Object>> inIdsToOrdersSent = new ConcurrentHashMap<>();
    private Map<Integer, Map<String, Object>> inIdsToOrdersConfirmed = new ConcurrentHashMap<>();
    private Map<String, Map<String, Object>> orderStatus;
    private List<Map<String, Object>> limits;
    private long previousOrderTime = 0;
    private String influxdbHost;
    private String influxdbPort;
    private String influxdbOrg;
    private String influxdbToken;
    private String influxdbBucket;
    private String influxdbUrl;
    

    public Management(String strategy, double startingMoney,
                     List<String> marketEventSecurities, List<String> marketEventQueue,
                     List<String> securities, String host, String botId) {
        super(marketEventSecurities, securities, 
            host != null ? host : "localhost", 
            botId != null ? (botId + "--" + UUID.randomUUID().toString()) : UUID.randomUUID().toString());

        String finalBotId = botId != null ? botId : (strategy + "--" + UUID.randomUUID().toString());

        this.strategy = strategy;
        this.startingMoney = startingMoney;
        this.cashBalance = startingMoney;
        this.netWorth = cashBalance;

        initializeMarketDict();
        initializeMidMarket();
        initializeInventory();
        initializeVwap();
        initializeOrderStatus();
        initializeLimits();
        loadInfluxDBConfig();
        
        logger.info(String.format("Management initialized for strategy: %s, starting money: %.2f", 
                   strategy, startingMoney));
    }
    
    private void initializeMarketDict() {
        marketDict = new HashMap<>();
        askTrend = new HashMap<>();
        bidTrend = new HashMap<>();
        
        for (String sec : getMarketEventSecurities()) {
            Map<String, Map<String, Object>> symDict = new HashMap<>();
            Map<String, Map<String, Object>> askTrendDict = new HashMap<>();
            Map<String, Map<String, Object>> bidTrendDict = new HashMap<>();
            
            for (String level : getMarketEventQueue()) {
                symDict.put(level, new HashMap<>());
                askTrendDict.put(level, new HashMap<>());
                bidTrendDict.put(level, new HashMap<>());
            }
            
            marketDict.put(sec, symDict);
            askTrend.put(sec, askTrendDict);
            bidTrend.put(sec, bidTrendDict);
        }
    }
    
    private void initializeMidMarket() {
        midMarket = new HashMap<>();
        for (String sec : getMarketEventSecurities()) {
            midMarket.put(sec, null);
        }
    }
    
    private void initializeInventory() {
        inventory = new HashMap<>();
        for (String sec : getSecurities()) {
            inventory.put(sec, 0.0);
        }
    }
    
    private void initializeVwap() {
        vwap = new HashMap<>();
        tradedVolume = new HashMap<>();
        for (String sec : getSecurities()) {
            vwap.put(sec, 0.0);
            tradedVolume.put(sec, 0.0);
        }
        latestLevelData = new HashMap<>();
    }
    
    private void initializeOrderStatus() {
        orderStatus = new HashMap<>();
        for (String sec : getSecurities()) {
            Map<String, Object> status = new HashMap<>();
            status.put("internal_id", -1);
            status.put("filled", false);
            orderStatus.put(sec, status);
        }
    }
    
    private void initializeLimits() {
        limits = new ArrayList<>();
        exIdsToInIds = new ArrayList<>();
        
        for (int i = 0; i < getSecurities().size(); i++) {
            Map<String, Object> limit = new HashMap<>();
            limit.put("TimeDelay", -1);
            limit.put("InventoryLimit", 1000000);
            limit.put("OrdersOutStandingLimit", 1000000);
            limit.put("OrdersSendLimit", 1000000);
            limit.put("ShutDown", false);
            limits.add(limit);
            
            exIdsToInIds.add(new HashMap<>());
        }
    }
    
    private void loadInfluxDBConfig() {
        Properties props = new Properties();
        String[] configPaths = {
            "/home/jovyan/SandboxEnv/InfluxSetup/db_config.ini",
            "/home/jovyan/SandboxEnv/SimRunEnv/config/db_config.ini",
            "config/db_config.ini"
        };
        
        boolean configLoaded = false;
        for (String path : configPaths) {
            try (FileInputStream input = new FileInputStream(path)) {
                props.load(input);
                configLoaded = true;
                break;
            } catch (IOException e) {
                // Try next path
            }
        }
        
        if (!configLoaded) {
            logger.warning("Could not load InfluxDB config file, using defaults");
        }
        
        influxdbHost = props.getProperty("influxdb_host", "localhost");
        influxdbPort = props.getProperty("influxdb_port", "8086");
        influxdbOrg = props.getProperty("influxdb_org", "myorg");
        influxdbToken = props.getProperty("bot_influxdb_token", "mytoken");
        influxdbBucket = props.getProperty("bot_influxdb_bucket", "mybucket");
        influxdbUrl = String.format("http://%s:%s", influxdbHost, influxdbPort);
        
        logger.info(String.format("InfluxDB configured: %s", influxdbUrl));
    }
    
    private void saveOrderBeingSent(Map<String, Object> order) {
        Integer orderNo = (Integer) order.get("orderNo");
        inIdsToOrdersSent.put(orderNo, order);
    }
    
    private boolean checkCondition(String symbol) {
        int secIdx = getSecurityIndex(symbol);
        if (secIdx == -1) return false;
        
        Map<String, Object> limit = limits.get(secIdx);
        
        if ((Boolean) limit.get("ShutDown")) {
            Map<String, Object> pnlDict = new HashMap<>();
            pnlDict.put("traderid", getBotId());
            pnlDict.put("pnl", netWorth / startingMoney - 1);
            pnlDict.put("dt", new Date());
            
            shutdown();
            logger.warning(String.format("Bot %s is shutting down and connection is closed!", getBotId()));
            System.exit(0);
        }
        
        if (netWorth < 0) {
            logger.warning(String.format("Bot %s has low net worth!", getBotId()));
        }
        
        long currentTime = System.currentTimeMillis();
        int timeDelay = (Integer) limit.get("TimeDelay");
        int inventoryLimit = (Integer) limit.get("InventoryLimit");
        int ordersOutstandingLimit = (Integer) limit.get("OrdersOutStandingLimit");
        int ordersSendLimit = (Integer) limit.get("OrdersSendLimit");
        
        long outstandingQty = inIdsToOrdersConfirmed.values().stream()
            .filter(order -> symbol.equals(order.get("symb")))
            .mapToLong(order -> ((Number) order.get("remainingQty")).longValue())
            .sum();
        
        long outstandingCount = inIdsToOrdersConfirmed.values().stream()
            .filter(order -> symbol.equals(order.get("symb")))
            .count();
        
        if (currentTime - previousOrderTime >= timeDelay &&
            inventory.get(symbol) <= inventoryLimit &&
            outstandingQty <= ordersOutstandingLimit &&
            outstandingCount <= ordersSendLimit) {
            return true;
        }
        
        logger.warning(String.format("Order skipped due to limit hit for %s!", symbol));
        return false;
    }
    
    public void cancelOrder(Map<String, Object> order) {
        super.cancelOrder(order);
    }
    
    public boolean sendOrder(Map<String, Object> order) {
        double origQty = ((Number) order.get("origQty")).doubleValue();
        double price = ((Number) order.get("price")).doubleValue();
        String symbol = (String) order.get("symb");
        
        if (origQty <= 0 || price <= 0) {
            return false;
        }
        
        if (checkCondition(symbol)) {
            saveOrderBeingSent(order);
            logger.fine(String.format("Order sent: %s - %s - %.4f", 
                       order.get("orderNo"), order.get("side"), price));
            super.sendOrder(order);
            previousOrderTime = System.currentTimeMillis();
            return true;
        }
        
        return false;
    }
    
    private void updateWithTrade(Map<String, Object> tradeObj, int side, int exId) {
        String symbol = (String) tradeObj.get("symbol");
        double tradeSize = ((Number) tradeObj.get("tradeSize")).doubleValue();
        double tradePrice = ((Number) tradeObj.get("tradePrice")).doubleValue();
        
        if (getSecurities().contains(symbol)) {
            updateInventory(symbol, tradeSize * side);
            
            String prefix = symbol.substring(0, 2);
            Integer points = valuePoint.get(prefix);
            if (points != null) {
                updateCash(tradeSize, margin * points * tradePrice * (-side));
            }
            
            updateOrderRemain(exId, tradeSize, symbol);
            updateInventoryValue();
            updateNetWorth();
            
            logger.fine(String.format("Cash: %.2f, Inventory Value: %.2f, Portfolio Value: %.2f",
                       cashBalance, inventoryValue, netWorth));
        }
    }
    
    private void updateInventory(String symbol, double size) {
        inventory.put(symbol, inventory.get(symbol) + size);
        logger.fine(String.format("Updated inventory for %s: %.2f", symbol, inventory.get(symbol)));
    }
    
    private void updateInventoryValue() {
        double totalValue = 0.0;
        for (String sec : getSecurities()) {
            Double midPrice = midMarket.get(sec);
            if (midPrice != null) {
                String prefix = sec.substring(0, 2);
                Integer points = valuePoint.get(prefix);
                if (points != null) {
                    totalValue += points * inventory.get(sec) * midPrice;
                }
            }
        }
        inventoryValue = totalValue;
        logger.fine(String.format("Updated inventory value: %.2f", inventoryValue));
    }
    
    private void updateCash(double size, double price) {
        cashBalance += size * price;
        logger.fine(String.format("Updated cash balance: %.2f", cashBalance));
    }
    
    private void updateNetWorth() {
        netWorth = cashBalance + inventoryValue;
        logger.fine(String.format("Updated net worth: %.2f", netWorth));
    }
    
    private int getSecurityIndex(String symbol) {
        for (int i = 0; i < getSecurities().size(); i++) {
            if (getSecurities().get(i).equals(symbol)) {
                return i;
            }
        }
        return -1;
    }
    
    private void updateOrderRemain(int exId, double size, String symbol) {
        int secIdx = getSecurityIndex(symbol);
        if (secIdx >= 0 && secIdx < exIdsToInIds.size()) {
            Map<Integer, Integer> exToInMap = exIdsToInIds.get(secIdx);
            Integer inId = exToInMap.get(exId);
            
            if (inId != null && inIdsToOrdersConfirmed.containsKey(inId)) {
                Map<String, Object> order = inIdsToOrdersConfirmed.get(inId);
                double remainingQty = ((Number) order.get("remainingQty")).doubleValue();
                remainingQty -= size;
                order.put("remainingQty", remainingQty);
                
                if (remainingQty <= 0.0) {
                    logger.fine(String.format("Order %d finished", inId));
                    inIdsToOrdersConfirmed.remove(inId);
                }
            }
        }
    }
    
    private TradeConditionResult conditionToAcceptTrade(Map<String, Object> tradeObj) {
        int exId = 0;
        int secIdx = getSecurityIndex((String) tradeObj.get("symbol"));
        
        double buyOrderNo = ((Number) tradeObj.get("buyOrderNo")).doubleValue();
        double sellOrderNo = ((Number) tradeObj.get("sellOrderNo")).doubleValue();
        double tradeSize = ((Number) tradeObj.get("tradeSize")).doubleValue();
        double tradePrice = ((Number) tradeObj.get("tradePrice")).doubleValue();
        
        logger.fine(String.format("Receiving Trade for %s: %.0f, %.0f, %.4f, %.2f",
                   tradeObj.get("symbol"), buyOrderNo, sellOrderNo, tradePrice, tradeSize));
        
        if (secIdx >= 0 && secIdx < exIdsToInIds.size()) {
            Map<Integer, Integer> exToInMap = exIdsToInIds.get(secIdx);
            
            if (exToInMap.containsKey((int) buyOrderNo)) {
                logger.fine(String.format("Buy Order %.0f is filled with quantity %.2f of price %.4f",
                           buyOrderNo, tradeSize, tradePrice));
                return new TradeConditionResult((int) buyOrderNo, 1);
            } else if (exToInMap.containsKey((int) sellOrderNo)) {
                logger.fine(String.format("Sell Order %.0f is filled with quantity %.2f of price %.4f",
                           sellOrderNo, tradeSize, tradePrice));
                return new TradeConditionResult((int) sellOrderNo, -1);
            }
        }
        
        return new TradeConditionResult(exId, 0);
    }
    
    private void updateWithAck(Map<String, Object> aMobj) {
        int inId = ((Number) aMobj.get("internalOrderNo")).intValue();
        int exId = ((Number) aMobj.get("orderNo")).intValue();
        String action = (String) aMobj.get("action");
        String symbol = (String) aMobj.get("symb");
        int secIdx = getSecurityIndex(symbol);
        
        if ("A".equals(action) && inIdsToOrdersSent.containsKey(inId)) {
            try {
                Map<String, Object> order = inIdsToOrdersSent.remove(inId);
                inIdsToOrdersConfirmed.put(inId, order);
                
                if (secIdx >= 0 && secIdx < exIdsToInIds.size()) {
                    exIdsToInIds.get(secIdx).put(exId, inId);
                    inIdsToExIds.put(inId, exId);
                }
                
                logger.fine(String.format("Order added: ExId: %d -> InId: %d", exId, inId));
                
            } catch (Exception e) {
                logger.log(Level.WARNING, String.format("Key %d not in dict, cannot be removed", inId), e);
            }
        } else if ("D".equals(action) && secIdx >= 0 && secIdx < exIdsToInIds.size()) {
            Map<Integer, Integer> exToInMap = exIdsToInIds.get(secIdx);
            if (exToInMap.containsKey(exId) && inIdsToOrdersConfirmed.containsKey(exToInMap.get(exId))) {
                try {
                    int orderInId = exToInMap.get(exId);
                    Map<String, Object> order = inIdsToOrdersConfirmed.remove(orderInId);
                    inIdsToOrdersSent.put(orderInId, order);
                    logger.fine(String.format("Order deleted: ExId: %d -> InId: %d", exId, orderInId));
                    
                } catch (Exception e) {
                    logger.log(Level.WARNING, String.format("Key %d not in dict, cannot be removed", inId), e);
                }
            }
        }
    }
    
    private void updateTrend(Map<String, Map<String, Map<String, Object>>> trend, 
                            String symbol, String level, double oldPrice, double newPrice) {
        Map<String, Object> trendLevel = trend.get(symbol).get(level);
        if (newPrice > oldPrice) {
            trendLevel.put("trend", 1);
        } else if (newPrice < oldPrice) {
            trendLevel.put("trend", -1);
        } else {
            trendLevel.put("trend", 0);
        }
    }
    
    private void updateMarketDict(Map<String, Object> tob) {
        if (marketDict == null) {
            logger.warning("marketDict is null, initializing...");
            initializeMarketDict();
            return;
        }
        String symbol = (String) tob.get("symb");
        if (marketDict == null) {
            logger.warning("marketDict is null, skipping update");
            return;
        }
        if (!marketDict.containsKey(symbol)) {
            logger.warning("Symbol " + symbol + " not found in marketDict, skipping update");
            return;
        }
        Map<String, Map<String, Object>> symDict = marketDict.get(symbol);
        if (symDict == null) {
            logger.warning("Symbol dict is null for " + symbol + ", skipping update");
            return;
        }
        for (String level : getMarketEventQueue()) {
            Map<String, Object> currentLevel = symDict.get(level);
            if (currentLevel == null) {
                logger.warning("Level " + level + " not found for symbol " + symbol);
                continue;
            }
        }

        for (String level : getMarketEventQueue()) {
            Object askPrice = tob.get(level + "AskPrice");
            Object bidPrice = tob.get(level + "BidPrice");
            Object askSize = tob.get(level + "AskSize");
            Object bidSize = tob.get(level + "BidSize");
            
            if (askPrice != null && bidPrice != null) {
                Map<String, Object> currentLevel = marketDict.get(symbol).get(level);
                
                if (!currentLevel.isEmpty()) {
                    double oldBidPrice = ((Number) currentLevel.get("BidPrice")).doubleValue();
                    double oldAskPrice = ((Number) currentLevel.get("AskPrice")).doubleValue();
                    double newBidPrice = ((Number) bidPrice).doubleValue();
                    double newAskPrice = ((Number) askPrice).doubleValue();
                    
                    updateTrend(bidTrend, symbol, level, oldBidPrice, newBidPrice);
                    updateTrend(askTrend, symbol, level, oldAskPrice, newAskPrice);
                }
                
                currentLevel.put("AskPrice", askPrice);
                currentLevel.put("BidPrice", bidPrice);
                currentLevel.put("AskSize", askSize);
                currentLevel.put("BidSize", bidSize);
            }
        }
        
        Map<String, Object> l1Data = marketDict.get(symbol).get("L1");
        if (!l1Data.isEmpty()) {
            double askPrice = ((Number) l1Data.get("AskPrice")).doubleValue();
            double bidPrice = ((Number) l1Data.get("BidPrice")).doubleValue();
            midMarket.put(symbol, (askPrice + bidPrice) / 2.0);
        }
    }

    private void updateLatestLevelData(Map<String, Object> tob) {
        if (latestLevelData == null) {
            logger.warning("latestLevelData is null, reinitializing...");
            latestLevelData = new HashMap<>();
        }
        
        String symbol = (String) tob.get("symb");
        if (symbol == null) {
            logger.warning("Symbol is null in tob object");
            return;
        }
        
        latestLevelData.put(symbol, tob);
    }
    
    public void saveRecord(String execAlgo, String symbol, String action, int qty, int slices, 
                        double timeT, int qtyExec, double tc, double penalty, double bp, double vwapValue) {
        try {
            try (InfluxDBClient client = InfluxDBClientFactory.create(influxdbUrl, influxdbToken.toCharArray(), influxdbOrg, influxdbBucket)) {         
                WriteApiBlocking writeApi = client.getWriteApiBlocking();
                Point point = Point.measurement("botresults")
                        .addTag("AgentID", getBotId())
                        .addTag("ExecAlgo", execAlgo)
                        .addField("Symb", symbol)
                        .addField("Action", action)
                        .addField("ExecTargetQty", (long)qty) 
                        .addField("ExecSlices", (long)slices)
                        .addField("ExecTime(secs)", (long)timeT)
                        .addField("ExecActualQty", (long)qtyExec)
                        .addField("TransactionCost", (double)tc) 
                        .addField("Penalty", (double)penalty) 
                        .addField("BenchmarkPrice", (double)bp)         
                        .addField("BenchmarkVWAP", (double)vwapValue)   
                        .time(Instant.now(), WritePrecision.NS);       
                writeApi.writePoint(point);
                logger.info("Record saved to InfluxDB successfully via official client");
            }
        } catch (Exception e) {
            logger.log(Level.WARNING, "Failed to save record to InfluxDB: " + e.getMessage());
            e.printStackTrace();
            //saveRecordToFile(execAlgo, symbol, action, qty, slices, timeT, qtyExec, tc, penalty, bp, vwapValue);
        }
    }

    @Override
    protected void callbackForTrades(Map<String, Object> tradeObj) {
        if (tradedVolume == null) {
            logger.warning("tradedVolume is null, reinitializing...");
            initializeVwap();
        }

        String symbol = (String) tradeObj.get("symbol");
        Object tradeSizeObj = tradeObj.get("tradeSize");
        Object tradePriceObj = tradeObj.get("tradePrice");
        
        if (tradeSizeObj == null || tradePriceObj == null) {
            logger.warning("Missing tradeSize or tradePrice in trade object");
            return;
        }

        double tradeSize = ((Number) tradeSizeObj).doubleValue();
        double tradePrice = ((Number) tradePriceObj).doubleValue();
        double currentVolume = tradedVolume.get(symbol);
        double currentVwap = vwap.get(symbol);
        double newVolume = currentVolume + tradeSize;
        if (newVolume > 0) {
            double newVwap = (currentVwap * currentVolume + tradePrice * tradeSize) / newVolume;
            vwap.put(symbol, newVwap);
            tradedVolume.put(symbol, newVolume);
        }
        TradeConditionResult result = conditionToAcceptTrade(tradeObj);
        if (result.side == -1 || result.side == 1) {
            updateWithTrade(tradeObj, result.side, result.exId);
            modelReactionToTrades(symbol, result.exId);
        }
    }
    
    @Override
    protected void callbackForAcks(Map<String, Object> aMobj) {
        String symbol = (String) aMobj.get("symb");
        String strategy = (String) aMobj.get("strategy");
        
        if (getSecurities().contains(symbol) && this.strategy.equals(strategy)) {
            updateWithAck(aMobj);
        }
    }
    
    @Override
    protected void callbackForLevels(Map<String, Object> tob) {
        updateMarketDict(tob);
        updateLatestLevelData(tob);
        String symbol = (String) tob.get("symb");
        if (getSecurities().contains(symbol)) {
            updateInventoryValue();
            updateNetWorth();
            modelReactionToLevel(tob);
        }
    }
    
    @Override
    protected void callbackForClearing(Map<String, Object> obj) {
        String symbol = (String) obj.get("symb");
        int secIdx = getSecurityIndex(symbol);
        
        if (getSecurities().contains(symbol) && secIdx != -1) {
            Map<String, Object> limit = limits.get(secIdx);
            limit.put("TimeDelay", obj.get("TimeDelay"));
            limit.put("InventoryLimit", obj.get("InventoryLimit"));
            limit.put("OrdersOutStandingLimit", obj.get("OrdersOutStandingLimit"));
            limit.put("OrdersSendLimit", obj.get("OrdersSendLimit"));
            limit.put("ShutDown", obj.get("ShutDown"));
            
            logger.info(String.format("Order limits updated by Clearing Agent for symbol: %s", symbol));
        } else {
            logger.warning(String.format("Order limits update failed for symbol: %s", symbol));
        }
    }
    
    protected void modelReactionToTrades(String symbol, int exId) {
    }
    
    protected void modelReactionToLevel(Map<String, Object> tob) {
    }
    
    public String getStrategy() { return strategy; }
    public double getStartingMoney() { return startingMoney; }
    public double getCashBalance() { return cashBalance; }
    public double getNetWorth() { return netWorth; }
    public double getInventoryValue() { return inventoryValue; }
    public Map<String, Map<String, Map<String, Object>>> getMarketDict() { return marketDict; }
    public Map<String, Double> getMidMarket() { return midMarket; }
    public Map<String, Double> getVwap() { return vwap; }
    public Map<String, Double> getTradedVolume() { return tradedVolume; }
    public Map<String, Double> getInventory() { return inventory; }
    public Map<Integer, Map<String, Object>> getInIdsToOrdersConfirmed() { return inIdsToOrdersConfirmed; }
    public Map<Integer, Integer> getInIdsToExIds() { return inIdsToExIds; }
    public int getNextInternalId() { return ++internalID; }
    public Map<Integer, Map<String, Object>> getInIdsToOrdersSent() { return inIdsToOrdersSent; }
    
    private static class TradeConditionResult {
        final int exId;
        final int side;
        
        TradeConditionResult(int exId, int side) {
            this.exId = exId;
            this.side = side;
        }
    }
}