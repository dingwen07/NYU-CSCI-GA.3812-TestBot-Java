import java.util.*;
import java.util.logging.Logger;
import java.util.logging.Level;
import java.util.UUID;

public class ExecutionBotJava extends Management {
    private static final Logger logger = Logger.getLogger(ExecutionBotJava.class.getName());
    private static final double PENALTY_PER_SHARE = 0.125;
    private static final int DEFAULT_SLICES = 10;
    private Map<String, Object> stat;
    
    public ExecutionBotJava(String strategy, double startingMoney, 
                       List<String> marketEventSecurities, List<String> marketEventQueue,
                       List<String> securities, String host, String botId) {
        super(strategy, startingMoney, marketEventSecurities, marketEventQueue, 
              securities, host, botId);
        
        String enhancedBotId = botId + "--" + java.util.UUID.randomUUID().toString();

        this.stat = new HashMap<>();

        logger.info("=== ExecutionBotJava constructor: starting thread ===");
        this.start();
        logger.info("=== ExecutionBotJava constructor: thread started, about to sleep ===");

        try {
            Thread.sleep(10000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.log(Level.WARNING, "Interrupted during initialization sleep", e);
        }
        
        logger.info("=== ExecutionBotJava constructor: sleep finished ===");
        logger.info("ExecutionBotJava initialized successfully");
    }
    
    public void startTask(String symbol, String action, int size) {
        logger.info("=== startTask called with symbol: " + symbol + ", action: " + action + ", size: " + size + " ===");
        int waitCount = 0;
        while (getMidMarket().get(symbol) == null && waitCount < 1000) {
            try {
                Thread.sleep(10); 
                waitCount++;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        logger.info("=== Market data wait finished, waitCount: " + waitCount + " ===");
        
        stat.put("strategy", getStrategy());
        stat.put("sym", symbol);
        stat.put("action", action);
        stat.put("qty_target", size);
        
        Double bp = getMidMarket().get(symbol);
        Double vwap = getVwap().get(symbol);
        
        if (bp == null) {
            bp = 100.0;
            logger.warning("No mid market price available for " + symbol + " after waiting, using default: " + bp);
        } else {
            logger.info("Market data received for " + symbol + ": bp=" + bp);
        }
        
        if (vwap == null) {
            vwap = bp; 
            logger.warning("No VWAP available for " + symbol + ", using bp as default: " + vwap);
        }
        
        stat.put("bp", bp);
        stat.put("vwap", vwap);
        logger.info(String.format("Task started: %s %d %s", action, size, symbol));
    }
    
    public void taskComplete(double pv, int qty, double timeT, int slices) {
        stat.put("pv", pv);
        stat.put("qty", qty);
        stat.put("time_t", timeT);
        stat.put("slices", slices);
        stop(stat, true);
    }
    
    public AggressiveOrderResult aggressiveOrders(int qty, String action, double execT) {
        if (getSecurities().isEmpty()) {
            logger.warning("No securities available for trading");
            return new AggressiveOrderResult(0.0, qty);
        }
        
        String sym = getSecurities().get(0);
        String bookSide = "buy".equals(action) ? "Ask" : "Bid";
        String side = "buy".equals(action) ? "B" : "S";
        Double benchmarkPriceObj = getMidMarket().get(sym);
        Double benchmarkVwapObj = getVwap().get(sym);
        double benchmarkPrice = 100.0;
        double benchmarkVwap = 0.0;

        try {
            if (benchmarkPriceObj != null) {
                benchmarkPrice = benchmarkPriceObj;
            }
            if (benchmarkVwapObj != null) {
                benchmarkVwap = benchmarkVwapObj;
            }
        } catch (Exception e) {
            System.out.println(String.format("Error: %s", e.getMessage()));
        }
                
        int qtyTarget = qty;
        long startTime = System.currentTimeMillis();
        double pv = 0.0;
        
        logger.info(String.format("Starting aggressive orders: %s %d %s", action, qty, sym));
        
        while (qty > 0 && (System.currentTimeMillis() - startTime) / 1000.0 < execT) {
            List<String> bookLevels = new ArrayList<>(getMarketEventQueue());
            
            int size = 0;
            List<Double> orderPrices = new ArrayList<>();
            List<Integer> orderQty = new ArrayList<>();
            
            // Determine order price/size to be executed
            while (size < qty && !bookLevels.isEmpty()) {
                String level = bookLevels.remove(0);
                try {
                    Map<String, Map<String, Object>> symbolData = getMarketDict().get(sym);
                    if (symbolData != null) {
                        Map<String, Object> levelData = symbolData.get(level);
                        if (levelData != null && !levelData.isEmpty()) {
                            Object levelSizeObj = levelData.get(bookSide + "Size");
                            Object levelPriceObj = levelData.get(bookSide + "Price");
                            
                            if (levelSizeObj != null && levelPriceObj != null) {
                                int levelSize = ((Number) levelSizeObj).intValue();
                                double levelPrice = ((Number) levelPriceObj).doubleValue();
                                
                                //System.out.println(String.format("level is %s, size in this level is %d, price in this level is %.4f",level, levelSize, levelPrice));
                                
                                int sizeLevel = Math.min(qty - size, levelSize);
                                size += sizeLevel;
                                
                                orderPrices.add(levelPrice);
                                orderQty.add(sizeLevel);
                                
                                //System.out.println(String.format("qty is %d, size_level is %d", qty, sizeLevel));
                            }
                        }
                    }
                } catch (Exception e) {
                    logger.log(Level.WARNING, "Error processing level data", e);
                }
            }
            
            //System.out.println("Order prices: " + orderPrices);
            //System.out.println("Order quantities: " + orderQty);
            
            List<Map<String, Object>> orders = new ArrayList<>();
            for (int i = 0; i < orderPrices.size(); i++) {
                double price = orderPrices.get(i);
                int orderSize = orderQty.get(i);
                
                Map<String, Object> order = createOrder(sym, price, orderSize, side);
                sendOrder(order);
                orders.add(order);
                
                logger.info(String.format("Aggressive order sent: %s: %s | %s | %d | %d | %.4f",
                           sym, order.get("orderNo"), side, orderSize, orderSize, price));
            }
            
            qty = processAggressiveOrders(orders, qty, action);
            pv += calculatePV(orders);
        }
        
        // Calculate final results
        double costQty;
        try {
            costQty = pv / (qtyTarget - qty) - benchmarkPrice;
        } catch (Exception e) {
            costQty = 999.99;
            benchmarkPrice = 999.99;
        }
        if ("buy".equals(action)) {
            costQty *= -1;
        }
        FinalLiquidationResult liquidation = finalLiquidation(qty, action);

        try {
            costQty = (pv + liquidation.pvFinal) / qtyTarget - benchmarkPrice;
            if ("buy".equals(action)) {
                costQty *= -1;
            }
        } catch (ArithmeticException e) {
            costQty = 999.99;
        }
        
        return new AggressiveOrderResult(pv, qty);
    }
    
    public TwapOrderResult twapOrders(int qty, String action, int nSlices, double execT) {
        if (getSecurities().isEmpty()) {
            logger.warning("No securities available for trading");
            return new TwapOrderResult(0.0, qty);
        }
        
        String sym = getSecurities().get(0);
        String bookSide = "buy".equals(action) ? "Ask" : "Bid";
        String side = "buy".equals(action) ? "B" : "S";
        Double benchmarkPriceObj = getMidMarket().get(sym);
        Double benchmarkVwapObj = getVwap().get(sym);
        double benchmarkPrice = 100.0;
        double benchmarkVwap = 0.0;

        try {
            if (benchmarkPriceObj != null) {
                benchmarkPrice = benchmarkPriceObj;
            }
            if (benchmarkVwapObj != null) {
                benchmarkVwap = benchmarkVwapObj;
            }
        } catch (Exception e) {
            System.out.println(String.format("Error: %s", e.getMessage()));
        }
        double preVwap = benchmarkVwap;
        
        int qtyTarget = qty;
        long startTime = System.currentTimeMillis();
        double maxTime = execT * nSlices;
        double pv = 0.0;
        int qtySlice = 0;
        
        logger.info(String.format("Starting TWAP orders: %s %d %s with %d slices", 
                   action, qty, sym, nSlices));
        
        for (int i = 0; i < nSlices && qty > 0; i++) {
            double expandRate = 1.0;
            Double currentVwapObj = getVwap().get(sym);
            if (currentVwapObj != null) {
                double currentVwap = currentVwapObj;
                
                if ("buy".equals(action)) {
                    expandRate = (currentVwap - preVwap < 0) ? 1.2 : 1.0;
                } else {
                    expandRate = (currentVwap - preVwap < 0) ? 1.0 : 1.2;
                }
                
                logger.info(String.format("pre_vwap: %.12f, current vwap: %.12f", preVwap, currentVwap));
                logger.info(String.format("expand_rate is %.1f", expandRate));
                
                preVwap = currentVwap;
            }
            
            int targetQ = (int) (qty / (nSlices - i) * expandRate);
            qtySlice = 0;
            
            List<String> bookLevels = new ArrayList<>(getMarketEventQueue());
            int size = 0;
            List<Double> orderPrices = new ArrayList<>();
            List<Integer> orderQty = new ArrayList<>();
            
            while (size < targetQ && !bookLevels.isEmpty()) {
                String level = bookLevels.remove(0);
                try {
                    Map<String, Map<String, Object>> symbolData = getMarketDict().get(sym);
                    if (symbolData != null) {
                        Map<String, Object> levelData = symbolData.get(level);
                        if (levelData != null && !levelData.isEmpty()) {
                            Object levelSizeObj = levelData.get(bookSide + "Size");
                            Object levelPriceObj = levelData.get(bookSide + "Price");
                            
                            if (levelSizeObj != null && levelPriceObj != null) {
                                int levelSize = ((Number) levelSizeObj).intValue();
                                double levelPrice = ((Number) levelPriceObj).doubleValue();
                                
                                logger.info(String.format("level is %s, size in this level is %.1f, price in this level is %.12f", level, (double)levelSize, levelPrice));
                                logger.info(String.format("[%.12f]", levelPrice));
                                int sizeLevel = Math.min(targetQ - size, levelSize);
                                logger.info(String.format("[%d]", sizeLevel));
                                size += sizeLevel;
                                
                                orderPrices.add(levelPrice);
                                orderQty.add(sizeLevel);
                            }
                        }
                    }
                } catch (Exception e) {
                    logger.log(Level.WARNING, "Error processing TWAP level data", e);
                }
            }
                        
            logger.info("Order prices: " + orderPrices);
            logger.info("Order quantities: " + orderQty);
            
            List<Map<String, Object>> orders = new ArrayList<>();
            for (int j = 0; j < orderPrices.size(); j++) {
                double price = orderPrices.get(j);
                int orderSize = orderQty.get(j);
                
                Map<String, Object> order = createOrder(sym, price, orderSize, side);
                sendOrder(order);
                orders.add(order);
                
                logger.info(String.format("Slice %d - twap order sent:", i + 1));
                logger.info(String.format("         %s: %s | %s | %d | %d | %.12f", sym, order.get("orderNo"), side, orderSize, orderSize, price));
                logger.info(String.format("Fully filled limit order:"));
                logger.info(String.format("         %s: %s | %s | %d | %.12f", sym, order.get("orderNo"), side, orderSize, price));
            }
            
            TwapSliceResult sliceResult = processTwapSlice(orders, qtySlice, pv);
            qtySlice = sliceResult.qtySlice;
            pv = sliceResult.pv;
            
            qty -= size - qtySlice;
            qtySlice += targetQ - size;
            
            if (maxTime + startTime / 1000.0 - System.currentTimeMillis() / 1000.0 < 1 && qty > 0) {
                AggressiveOrderResult result = aggressiveOrders(qty, action, execT);
                pv += result.pv;
                qtySlice = result.qty;
                break;
            }
        }
        
        double costQty;
        try {
            costQty = pv / (qtyTarget - qtySlice) - benchmarkPrice;
            if ("buy".equals(action)) {
                costQty *= -1;
            }
        } catch (ArithmeticException e) {
            costQty = 999.99;
            benchmarkPrice = 999.99;
        }
        
        logger.info(String.format(""));
        logger.info(String.format("         Slicing order: %s %d %s", action, qtyTarget - qtySlice, sym));
        logger.info(String.format("         Given %d slices per %sf seconds:", nSlices, execT));
        logger.info(String.format("         Transaction cost: %sf per share", costQty));
        logger.info(String.format("         Benchmark price: %sf", benchmarkPrice));
        logger.info(String.format("         Benchmark VWAP: %sf", benchmarkVwap));
        FinalLiquidationResult liquidation = finalLiquidation(qtySlice, action);
        
        try {
            costQty = (pv + liquidation.pvFinal) / qtyTarget - benchmarkPrice;
            if ("buy".equals(action)) {
                costQty *= -1;
            }
        } catch (ArithmeticException e) {
            costQty = 999.99;
        }
        logger.info(String.format("TWAP execution completed - %d slices executed for %s %d %s", nSlices, action, qtyTarget - qty, sym));
        return new TwapOrderResult(pv, qtySlice);
    }

    public FinalLiquidationResult finalLiquidation(int qty, String action) {
        double penalty = 0.0;
        double pvFinal = 0.0;
        
        if (qty > 0) {
            AggressiveOrderResult result = aggressiveOrders(qty, action, 30);
            pvFinal = result.pv;
            penalty = PENALTY_PER_SHARE * qty;
        }
        
        return new FinalLiquidationResult(penalty, pvFinal);
    }
    
    private Map<String, Object> createOrder(String symbol, double price, int qty, String side) {
        Map<String, Object> order = new HashMap<>();
        order.put("symb", symbol);
        order.put("price", price);
        order.put("origQty", qty);
        order.put("status", "A");
        order.put("remainingQty", qty);
        order.put("action", "A");
        order.put("side", side);
        order.put("FOK", 0);
        order.put("AON", 0);
        order.put("strategy", getStrategy());
        order.put("orderNo", getNextInternalId());
        
        return order;
    }
    
    private int processAggressiveOrders(List<Map<String, Object>> orders, int qty, String action) {
        int remainingQty = 0;
        
        for (Map<String, Object> order : orders) {
            int inId = (Integer) order.get("orderNo");
            
            if (getInIdsToOrdersConfirmed().containsKey(inId)) {
                Map<String, Object> confirmedOrder = getInIdsToOrdersConfirmed().get(inId);
                confirmedOrder.put("orderNo", getInIdsToExIds().get(inId));
                
                cancelOrder(confirmedOrder);
                
                int orderRemainingQty = ((Number) confirmedOrder.get("remainingQty")).intValue();
                remainingQty += orderRemainingQty;
                
                logger.info(String.format("Cancelled order: %s: %s | %s | %d | %d | %.4f",
                           confirmedOrder.get("symb"), confirmedOrder.get("orderNo"),
                           confirmedOrder.get("side"), confirmedOrder.get("origQty"),
                           orderRemainingQty, confirmedOrder.get("price")));
            } else {
                logger.info(String.format("Fully filled aggressive order: %s: %s | %s | %d | %.4f",
                           order.get("symb"), order.get("orderNo"), order.get("side"),
                           order.get("remainingQty"), order.get("price")));
            }
        }
        
        return remainingQty;
    }

    private TwapSliceResult processTwapSlice(List<Map<String, Object>> orders, int qtySlice, double pv) {
        for (Map<String, Object> order : orders) {
            int inId = (Integer) order.get("orderNo");
            
            if (getInIdsToOrdersConfirmed().containsKey(inId)) {
                Map<String, Object> confirmedOrder = getInIdsToOrdersConfirmed().get(inId);
                confirmedOrder.put("orderNo", getInIdsToExIds().get(inId));
                
                cancelOrder(confirmedOrder);
                
                int remainingQty = ((Number) confirmedOrder.get("remainingQty")).intValue();
                int origQty = ((Number) confirmedOrder.get("origQty")).intValue();
                double price = ((Number) confirmedOrder.get("price")).doubleValue();
                
                qtySlice += remainingQty;
                pv += price * (origQty - remainingQty);
                
                logger.info(String.format("Cancelled limit order %d out of %d: %s: %s | %s | %d | %.4f",
                           remainingQty, origQty, confirmedOrder.get("symb"),
                           confirmedOrder.get("orderNo"), confirmedOrder.get("side"),
                           remainingQty, price));
            } else {
                int origQty = ((Number) order.get("origQty")).intValue();
                double price = ((Number) order.get("price")).doubleValue();
                pv += price * origQty;
                
                logger.fine(String.format("Fully filled limit order: %s: %s | %s | %d | %.4f",
                           order.get("symb"), order.get("orderNo"), order.get("side"),
                           order.get("remainingQty"), price));
            }
        }
        
        return new TwapSliceResult(qtySlice, pv);
    }
    
    private double calculatePV(List<Map<String, Object>> orders) {
        double pv = 0.0;
        for (Map<String, Object> order : orders) {
            double price = ((Number) order.get("price")).doubleValue();
            int origQty = ((Number) order.get("origQty")).intValue();
            int remainingQty = ((Number) order.get("remainingQty")).intValue();
            pv += price * (origQty - remainingQty);
        }
        return pv;
    }

public void stop(Map<String, Object> stat, boolean log) {
    String execAlgo = (String) stat.get("strategy");
    String symbol = (String) stat.get("sym");
    String action = (String) stat.get("action");
    double pv = ((Number) stat.get("pv")).doubleValue();
    int qtyTarget = ((Number) stat.get("qty_target")).intValue();
    int qty = ((Number) stat.get("qty")).intValue();
    Object bpObj = stat.get("bp");
    double benchmarkPrice = (bpObj != null) ? ((Number) bpObj).doubleValue() : 100.0;
    Object vwapObj = stat.get("vwap");
    double benchmarkVwap = (vwapObj != null) ? ((Number) vwapObj).doubleValue() : 100.0;
    double timeT = ((Number) stat.get("time_t")).doubleValue();
    int slices = ((Number) stat.get("slices")).intValue();
    int qtyExec = qtyTarget - qty;
    double tc = pv / qtyTarget - benchmarkPrice; 

    if ("buy".equals(action)) {
        tc *= -1;
    }
    double penalty = Math.abs(qty) * 0.125; 
    
    if (log) {
        logger.info(String.format("\n\t %s order: %s %d %s\n\t Given %.1f seconds: \n\t Transaction cost: %.6f per share\n\t Benchmark price: %.6f\n\t Benchmark VWAP: %.6f", 
                execAlgo, action, qtyExec, symbol, timeT, tc, benchmarkPrice, benchmarkVwap));
    }

    saveRecord(execAlgo, symbol, action, qtyTarget, slices, timeT,
              qtyExec, tc, penalty, benchmarkPrice, benchmarkVwap);
    
    logger.info("Bot done and connection is closed!");
    clearAllBotData();
}

private void clearAllBotData() {
    logger.info("Clearing all bot data...");
    if (stat != null) {
        stat.clear();
        stat = null;
    }
    clearBotOrders();
    System.gc();
    logger.info("All bot data cleared");
    System.exit(0);
}

private void clearBotOrders() {
    String botId = getBotId();
    if (getInIdsToOrdersConfirmed() != null) {
        getInIdsToOrdersConfirmed().entrySet().removeIf(entry -> {
            Map<String, Object> order = entry.getValue();
            return botId.equals(order.get("strategy"));
        });
    }
    if (getInIdsToOrdersSent() != null) {
        getInIdsToOrdersSent().entrySet().removeIf(entry -> {
            Map<String, Object> order = entry.getValue();
            return botId.equals(order.get("strategy"));
        });
    }
    if (getInIdsToExIds() != null) {
        getInIdsToExIds().clear();
    }
    logger.info("Bot orders cleared");
}

    public static void main(String[] args) {
        Map<String, String> arguments = parseArguments(args);
        
        String strategy = arguments.getOrDefault("strategy", "TWAP");
        String symbol = arguments.getOrDefault("symbol", "ZBH0:MBO");
        String action = arguments.getOrDefault("action", "buy");
        int size = Integer.parseInt(arguments.getOrDefault("size", "100"));
        int maxTime = Integer.parseInt(arguments.getOrDefault("maxtime", "120"));
        String username = arguments.getOrDefault("username", "test");
        String password = arguments.getOrDefault("password", "test");
        String botId = arguments.getOrDefault("bot_id", "test");
        List<String> marketEventSecurities = Arrays.asList(symbol);
        List<String> marketEventQueue = Arrays.asList("L1", "L2", "L3", "L4", "L5");
        List<String> securities = marketEventSecurities;
        String host = "localhost";
        double startingMoney = 1000000000.0;
        
        logger.info("Starting ExecutionBotJava with parameters:");
        logger.info(String.format("Strategy: %s, Symbol: %s, Action: %s, Size: %d, MaxTime: %d, Username: %s, BotId: %s", 
                   strategy, symbol, action, size, maxTime, username, botId));
            
        long startTime = System.currentTimeMillis();
        
        try {
            logger.info("=== About to create ExecutionBotJava instance ===");

            ExecutionBotJava execBot = new ExecutionBotJava(strategy, startingMoney, 
                                                   marketEventSecurities, marketEventQueue, 
                                                   securities, host, botId);
            logger.info("=== ExecutionBotJava created, about to call startTask ===");

            execBot.startTask(symbol, action, size);
            logger.info("=== startTask called, about to call twapOrders ===");
            
            int numSlices = DEFAULT_SLICES;
            TwapOrderResult result = execBot.twapOrders(size, action, numSlices, maxTime / numSlices);
            
            long endTime = System.currentTimeMillis();
            double executionTime = (endTime - startTime) / 1000.0;
            
            execBot.taskComplete(result.pv, result.qty, executionTime, numSlices);
            
        } catch (Exception e) {
            logger.log(Level.SEVERE, "Error executing bot", e);
            System.exit(1);
        }
    }
    
    private static Map<String, String> parseArguments(String[] args) {
        Map<String, String> arguments = new HashMap<>();
        
        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if (arg.startsWith("--")) {
                String key;
                String value;
                
                if (arg.contains("=")) {
                    String[] parts = arg.substring(2).split("=", 2);
                    key = parts[0];
                    value = parts.length > 1 ? parts[1].replaceAll("'", "") : "";
                } else {
                    key = arg.substring(2);
                    if (i + 1 < args.length && !args[i + 1].startsWith("--")) {
                        value = args[i + 1].replaceAll("'", "");
                        i++; 
                    } else {
                        value = "";
                    }
                }
                
                arguments.put(key, value);
            }
        }
        
        return arguments;
    }
    
    // Result classes
    public static class AggressiveOrderResult {
        public final double pv;
        public final int qty;
        
        public AggressiveOrderResult(double pv, int qty) {
            this.pv = pv;
            this.qty = qty;
        }
    }
    
    public static class TwapOrderResult {
        public final double pv;
        public final int qty;
        
        public TwapOrderResult(double pv, int qty) {
            this.pv = pv;
            this.qty = qty;
        }
    }
    
    public static class FinalLiquidationResult {
        public final double penalty;
        public final double pvFinal;
        
        public FinalLiquidationResult(double penalty, double pvFinal) {
            this.penalty = penalty;
            this.pvFinal = pvFinal;
        }
    }
    
    private static class TwapSliceResult {
        public final int qtySlice;
        public final double pv;
        
        public TwapSliceResult(int qtySlice, double pv) {
            this.qtySlice = qtySlice;
            this.pv = pv;
        }
    }
}