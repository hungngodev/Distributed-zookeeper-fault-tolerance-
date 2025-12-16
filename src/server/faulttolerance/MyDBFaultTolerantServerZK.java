package server.faulttolerance;

import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import edu.umass.cs.nio.AbstractBytePacketDemultiplexer;
import edu.umass.cs.nio.MessageNIOTransport;
import edu.umass.cs.nio.interfaces.NodeConfig;
import edu.umass.cs.nio.nioutils.NIOHeader;
import edu.umass.cs.nio.nioutils.NodeConfigUtils;
import edu.umass.cs.utils.Util;
import org.apache.zookeeper.*;
import org.apache.zookeeper.data.Stat;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;
import server.ReplicatedServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.logging.Level;
import java.util.logging.Logger;

public class MyDBFaultTolerantServerZK extends server.MyDBSingleServer {

    public static final int SLEEP = 1000;
    public static final boolean DROP_TABLES_AFTER_TESTS = true;
    public static final int MAX_LOG_SIZE = 400;
    public static final int DEFAULT_PORT = 2181;

    private static final String ZK_ROOT = "/ftdb";
    private static final String ZK_REQUESTS = ZK_ROOT + "/requests";
    private static final String ZK_CHECKPOINT = ZK_ROOT + "/checkpoint";
    private static final String ZK_CHECKPOINT_SEQ = ZK_CHECKPOINT + "/seq";
    private static final String TABLE_NAME = "grade";

    private static final Logger log = Logger.getLogger(MyDBFaultTolerantServerZK.class.getName());

    private final String myID;
    private final ZooKeeper zk;
    private final Session session;
    private final Cluster cluster;
    private final MessageNIOTransport<String, String> serverMessenger;
    private final ConcurrentHashMap<String, NIOHeader> pendingResponses;
    private final Object executionLock = new Object();
    
    private volatile long lastExecutedSeq = -1;
    private volatile long checkpointSeq = -1;
    private volatile boolean running = true;

    public MyDBFaultTolerantServerZK(NodeConfig<String> nodeConfig, String myID, 
            InetSocketAddress isaDB) throws IOException {
        super(new InetSocketAddress(nodeConfig.getNodeAddress(myID),
                nodeConfig.getNodePort(myID) - ReplicatedServer.SERVER_PORT_OFFSET), isaDB, myID);
        
        this.myID = myID;
        this.pendingResponses = new ConcurrentHashMap<>();
        
        this.cluster = Cluster.builder().addContactPoint(isaDB.getHostName()).build();
        this.session = cluster.connect(myID);
        
        this.serverMessenger = new MessageNIOTransport<>(myID, nodeConfig,
                new AbstractBytePacketDemultiplexer() {
                    @Override
                    public boolean handleMessage(byte[] bytes, NIOHeader nioHeader) {
                        handleMessageFromServer(bytes, nioHeader);
                        return true;
                    }
                }, true);
        
        ZooKeeper tempZk = null;
        try {
            CountDownLatch connLatch = new CountDownLatch(1);
            tempZk = new ZooKeeper("localhost:" + DEFAULT_PORT, 10000, event -> {
                if (event.getState() == Watcher.Event.KeeperState.SyncConnected) {
                    connLatch.countDown();
                }
            });
            connLatch.await();
            initZkStructure(tempZk);
        } catch (Exception e) {
            log.log(Level.SEVERE, "{0} failed to connect to Zookeeper", myID);
            throw new IOException(e);
        }
        this.zk = tempZk;
        
        recoverFromCheckpoint();
        startRequestProcessor();
        
        log.log(Level.INFO, "{0} started successfully", myID);
    }

    private void initZkStructure(ZooKeeper zk) throws Exception {
        createIfNotExists(zk, ZK_ROOT, new byte[0], CreateMode.PERSISTENT);
        createIfNotExists(zk, ZK_REQUESTS, new byte[0], CreateMode.PERSISTENT);
        createIfNotExists(zk, ZK_CHECKPOINT, new byte[0], CreateMode.PERSISTENT);
    }

    private void createIfNotExists(ZooKeeper zk, String path, byte[] data, 
            CreateMode mode) throws Exception {
        if (zk.exists(path, false) == null) {
            try {
                zk.create(path, data, ZooDefs.Ids.OPEN_ACL_UNSAFE, mode);
            } catch (KeeperException.NodeExistsException ignored) {
            }
        }
    }

    private void recoverFromCheckpoint() {
        try {
            Stat stat = zk.exists(ZK_CHECKPOINT_SEQ, false);
            if (stat != null) {
                byte[] data = zk.getData(ZK_CHECKPOINT_SEQ, false, null);
                if (data != null && data.length > 0) {
                    checkpointSeq = Long.parseLong(new String(data));
                    lastExecutedSeq = checkpointSeq;
                }
            }
            
            String checkpointDataPath = ZK_CHECKPOINT + "/" + myID + "_data";
            stat = zk.exists(checkpointDataPath, false);
            if (stat != null) {
                byte[] data = zk.getData(checkpointDataPath, false, null);
                if (data != null && data.length > 0) {
                    restoreTableFromCheckpoint(new String(data));
                }
            }
        } catch (Exception e) {
            log.log(Level.WARNING, "{0} checkpoint recovery failed: {1}", 
                    new Object[]{myID, e.getMessage()});
        }
    }

    private void restoreTableFromCheckpoint(String checkpointData) {
        try {
            JSONObject checkpoint = new JSONObject(checkpointData);
            JSONArray rows = checkpoint.getJSONArray("rows");
            
            for (int i = 0; i < rows.length(); i++) {
                JSONObject row = rows.getJSONObject(i);
                int id = row.getInt("id");
                JSONArray events = row.getJSONArray("events");
                
                StringBuilder eventList = new StringBuilder("[");
                for (int j = 0; j < events.length(); j++) {
                    if (j > 0) eventList.append(",");
                    eventList.append(events.getInt(j));
                }
                eventList.append("]");
                
                String cql = "INSERT INTO " + TABLE_NAME + " (id, events) VALUES (" 
                        + id + ", " + eventList.toString() + ")";
                session.execute(cql);
            }
        } catch (JSONException e) {
            log.log(Level.WARNING, "{0} failed to restore from checkpoint: {1}", 
                    new Object[]{myID, e.getMessage()});
        }
    }

    private void startRequestProcessor() {
        Thread processor = new Thread(() -> {
            while (running) {
                try {
                    processRequests();
                    Thread.sleep(50);
                } catch (InterruptedException e) {
                    break;
                } catch (Exception e) {
                    log.log(Level.WARNING, "{0} request processor error: {1}", 
                            new Object[]{myID, e.getMessage()});
                }
            }
        });
        processor.setDaemon(true);
        processor.start();
    }

    private void processRequests() throws Exception {
        List<String> children = zk.getChildren(ZK_REQUESTS, false);
        if (children.isEmpty()) return;
        
        Collections.sort(children);
        
        synchronized (executionLock) {
            for (String child : children) {
                long seq = extractSequence(child);
                if (seq <= lastExecutedSeq) continue;
                if (seq != lastExecutedSeq + 1) continue;
                
                String path = ZK_REQUESTS + "/" + child;
                try {
                    byte[] data = zk.getData(path, false, null);
                    if (data == null || data.length == 0) continue;
                    
                    JSONObject reqObj = new JSONObject(new String(data));
                    String request = reqObj.getString("request");
                    String origin = reqObj.getString("origin");
                    String reqId = reqObj.optString("reqId", "");
                    
                    try {
                        session.execute(request);
                    } catch (Exception e) {
                        log.log(Level.WARNING, "{0} CQL execution failed: {1}", 
                                new Object[]{myID, e.getMessage()});
                    }
                    
                    lastExecutedSeq = seq;
                    
                    if (origin.equals(myID) && !reqId.isEmpty()) {
                        NIOHeader header = pendingResponses.remove(reqId);
                        if (header != null) {
                            sendClientResponse(header, request);
                        }
                    }
                    
                    performCheckpointingIfNeeded();
                    
                } catch (KeeperException.NoNodeException ignored) {
                }
            }
        }
    }

    private long extractSequence(String znodeName) {
        int idx = znodeName.lastIndexOf('_');
        if (idx < 0) return -1;
        try {
            return Long.parseLong(znodeName.substring(idx + 1));
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    private void sendClientResponse(NIOHeader header, String request) {
        try {
            String response = "[success:" + request + "]";
            this.clientMessenger.send(header.sndr, response.getBytes());
        } catch (IOException e) {
            log.log(Level.WARNING, "{0} failed to send response: {1}", 
                    new Object[]{myID, e.getMessage()});
        }
    }

    private void performCheckpointingIfNeeded() {
        long requestsSinceCheckpoint = lastExecutedSeq - checkpointSeq;
        if (requestsSinceCheckpoint < MAX_LOG_SIZE - 50) return;
        
        try {
            JSONObject checkpoint = new JSONObject();
            JSONArray rows = new JSONArray();
            
            for (Row row : session.execute("SELECT id, events FROM " + TABLE_NAME)) {
                JSONObject rowObj = new JSONObject();
                rowObj.put("id", row.getInt("id"));
                JSONArray events = new JSONArray();
                List<Integer> eventList = row.getList("events", Integer.class);
                if (eventList != null) {
                    for (Integer event : eventList) {
                        events.put(event);
                    }
                }
                rowObj.put("events", events);
                rows.put(rowObj);
            }
            checkpoint.put("rows", rows);
            
            String checkpointDataPath = ZK_CHECKPOINT + "/" + myID + "_data";
            byte[] checkpointBytes = checkpoint.toString().getBytes();
            
            Stat stat = zk.exists(checkpointDataPath, false);
            if (stat == null) {
                zk.create(checkpointDataPath, checkpointBytes, 
                        ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
            } else {
                zk.setData(checkpointDataPath, checkpointBytes, -1);
            }
            
            byte[] seqBytes = String.valueOf(lastExecutedSeq).getBytes();
            stat = zk.exists(ZK_CHECKPOINT_SEQ, false);
            if (stat == null) {
                zk.create(ZK_CHECKPOINT_SEQ, seqBytes, 
                        ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
            } else {
                zk.setData(ZK_CHECKPOINT_SEQ, seqBytes, -1);
            }
            
            checkpointSeq = lastExecutedSeq;
            
            deleteOldRequests();
            
        } catch (Exception e) {
            log.log(Level.WARNING, "{0} checkpointing failed: {1}", 
                    new Object[]{myID, e.getMessage()});
        }
    }

    private void deleteOldRequests() {
        try {
            List<String> children = zk.getChildren(ZK_REQUESTS, false);
            for (String child : children) {
                long seq = extractSequence(child);
                if (seq > 0 && seq <= checkpointSeq) {
                    try {
                        zk.delete(ZK_REQUESTS + "/" + child, -1);
                    } catch (KeeperException.NoNodeException ignored) {
                    }
                }
            }
        } catch (Exception e) {
            log.log(Level.WARNING, "{0} failed to delete old requests: {1}", 
                    new Object[]{myID, e.getMessage()});
        }
    }

    @Override
    protected void handleMessageFromClient(byte[] bytes, NIOHeader header) {
        String request = new String(bytes);
        
        try {
            JSONObject json = new JSONObject(request);
            if (json.has("REQUEST")) {
                request = json.getString("REQUEST");
            }
        } catch (JSONException ignored) {
        }
        
        String reqId = UUID.randomUUID().toString();
        pendingResponses.put(reqId, header);
        
        try {
            JSONObject reqObj = new JSONObject();
            reqObj.put("request", request);
            reqObj.put("origin", myID);
            reqObj.put("reqId", reqId);
            
            zk.create(ZK_REQUESTS + "/req_", reqObj.toString().getBytes(),
                    ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT_SEQUENTIAL);
                    
        } catch (Exception e) {
            log.log(Level.SEVERE, "{0} failed to create request znode: {1}", 
                    new Object[]{myID, e.getMessage()});
            pendingResponses.remove(reqId);
            try {
                String response = "[error:" + e.getMessage() + "]";
                this.clientMessenger.send(header.sndr, response.getBytes());
            } catch (IOException ignored) {
            }
        }
    }

    protected void handleMessageFromServer(byte[] bytes, NIOHeader header) {
    }

    @Override
    public void close() {
        running = false;
        try {
            if (zk != null) zk.close();
        } catch (InterruptedException ignored) {
        }
        if (session != null) session.close();
        if (cluster != null) cluster.close();
        if (serverMessenger != null) serverMessenger.stop();
        super.close();
    }

    public static enum CheckpointRecovery {
        CHECKPOINT, RESTORE;
    }

    public static void main(String[] args) throws IOException {
        new MyDBFaultTolerantServerZK(NodeConfigUtils.getNodeConfigFromFile(
                args[0], ReplicatedServer.SERVER_PREFIX, ReplicatedServer.SERVER_PORT_OFFSET), 
                args[1], 
                args.length > 2 ? Util.getInetSocketAddressFromString(args[2]) 
                        : new InetSocketAddress("localhost", 9042));
    }
}