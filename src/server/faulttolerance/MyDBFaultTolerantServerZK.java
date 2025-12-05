package server.faulttolerance;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.logging.Level;
import java.util.logging.Logger;

import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.data.Stat;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;

import client.AVDBClient;
import edu.umass.cs.nio.AbstractBytePacketDemultiplexer;
import edu.umass.cs.nio.MessageNIOTransport;
import edu.umass.cs.nio.interfaces.NodeConfig;
import edu.umass.cs.nio.nioutils.NIOHeader;
import edu.umass.cs.nio.nioutils.NodeConfigUtils;
import server.ReplicatedServer;
import server.SingleServer;

public class MyDBFaultTolerantServerZK extends SingleServer {

    protected static final Logger log = Logger.getLogger(MyDBFaultTolerantServerZK.class.getName());

    public static final int SLEEP = 1000;
    public static final boolean DROP_TABLES_AFTER_TESTS = true;
    
    private static final String ZK_HOST = "localhost";
    private static final int ZK_PORT = 2181;
    private static final int ZK_SESSION_TIMEOUT = 3000;
    
    private static final String REQUESTS_PATH = "/requests";
    private static final String CHECKPOINT_PATH = "/checkpoint";
    
    public static final int MAX_LOG_SIZE = 400;
    private static final int CHECKPOINT_INTERVAL = MAX_LOG_SIZE / 2;
    
    private ZooKeeper zk;
    private final CountDownLatch zkConnected = new CountDownLatch(1);
    
    private final Session cassandraSession;
    private final Cluster cluster;
    
    private final String myID;
    private final String tableName = "grade";
    private long lastExecutedSeq = -1;
    private int requestsSinceCheckpoint = 0;
    
    private final ExecutorService executor;
    private volatile boolean running = true;

    public MyDBFaultTolerantServerZK(NodeConfig<String> nodeConfig, String myID,
                                     InetSocketAddress isaDB) throws IOException {
        super(new InetSocketAddress(nodeConfig.getNodeAddress(myID),
                nodeConfig.getNodePort(myID) - ReplicatedServer.SERVER_PORT_OFFSET), 
              isaDB, myID);
        
        this.myID = myID;
        
        this.cluster = Cluster.builder().addContactPoint(isaDB.getHostName()).build();
        this.cassandraSession = cluster.connect(myID);
        log.log(Level.INFO, "{0} connected to Cassandra keyspace {1}", new Object[]{myID, myID});
        
        try {
            connectToZooKeeper();
            initZKPaths();
            recoverState();
        } catch (Exception e) {
            log.log(Level.SEVERE, "{0} failed to initialize ZK", myID);
            throw new IOException("Failed to initialize ZooKeeper", e);
        }
        
        this.executor = Executors.newSingleThreadExecutor();
        this.executor.submit(this::processRequests);
        
        log.log(Level.INFO, "Server {0} started with ZooKeeper fault tolerance", myID);
    }

    private void connectToZooKeeper() throws IOException, InterruptedException {
        this.zk = new ZooKeeper(ZK_HOST + ":" + ZK_PORT, ZK_SESSION_TIMEOUT, new Watcher() {
            @Override
            public void process(WatchedEvent event) {
                if (event.getState() == Event.KeeperState.SyncConnected) {
                    zkConnected.countDown();
                }
            }
        });
        zkConnected.await();
        log.log(Level.INFO, "{0} connected to ZooKeeper", myID);
    }

    private void initZKPaths() throws KeeperException, InterruptedException {
        createPathIfNotExists(REQUESTS_PATH);
        createPathIfNotExists(CHECKPOINT_PATH);
    }

    private void createPathIfNotExists(String path) throws KeeperException, InterruptedException {
        try {
            if (zk.exists(path, false) == null) {
                zk.create(path, new byte[0], ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
            }
        } catch (KeeperException.NodeExistsException e) {
        }
    }

    private void recoverState() throws Exception {
        String checkpointPath = CHECKPOINT_PATH + "/" + myID;
        Stat stat = zk.exists(checkpointPath, false);
        
        if (stat != null) {
            byte[] data = zk.getData(checkpointPath, false, null);
            if (data != null && data.length > 0) {
                JSONObject checkpoint = new JSONObject(new String(data));
                lastExecutedSeq = checkpoint.getLong("lastSeq");
                
                JSONArray tableState = checkpoint.optJSONArray("tableState");
                if (tableState != null) {
                    restoreTableState(tableState);
                }
                
                log.log(Level.INFO, "{0} restored from checkpoint, lastSeq={1}", 
                        new Object[]{myID, lastExecutedSeq});
            }
        }
        
        replayPendingRequests();
    }

    private void restoreTableState(JSONArray tableState) {
        cassandraSession.execute("TRUNCATE " + tableName);
        
        for (int i = 0; i < tableState.length(); i++) {
            try {
                JSONObject row = tableState.getJSONObject(i);
                int id = row.getInt("id");
                JSONArray events = row.getJSONArray("events");
                
                StringBuilder sb = new StringBuilder("[");
                for (int j = 0; j < events.length(); j++) {
                    if (j > 0) sb.append(",");
                    sb.append(events.getInt(j));
                }
                sb.append("]");
                
                cassandraSession.execute("INSERT INTO " + tableName + " (id, events) VALUES (" 
                        + id + ", " + sb.toString() + ")");
            } catch (JSONException e) {
                log.log(Level.WARNING, "Error restoring row", e);
            }
        }
    }

    private void replayPendingRequests() throws KeeperException, InterruptedException {
        List<String> children = zk.getChildren(REQUESTS_PATH, false);
        Collections.sort(children);
        
        for (String child : children) {
            long seq = extractSeqNum(child);
            if (seq > lastExecutedSeq) {
                try {
                    byte[] data = zk.getData(REQUESTS_PATH + "/" + child, false, null);
                    if (data != null) {
                        String request = new String(data);
                        executeRequest(request);
                        lastExecutedSeq = seq;
                        requestsSinceCheckpoint++;
                    }
                } catch (KeeperException.NoNodeException e) {
                }
            }
        }
        
        log.log(Level.INFO, "{0} replayed requests up to seq={1}", 
                new Object[]{myID, lastExecutedSeq});
    }

    @Override
    protected void handleMessageFromClient(byte[] bytes, NIOHeader header) {
        String message = new String(bytes);
        log.log(Level.INFO, "{0} received client message: {1}", new Object[]{myID, message});
        
        try {
            String request = message;
            JSONObject json = null;
            try {
                json = new JSONObject(message);
                request = json.getString(AVDBClient.Keys.REQUEST.toString());
            } catch (JSONException e) {
            }
            
            String path = zk.create(
                REQUESTS_PATH + "/req-", 
                request.getBytes(), 
                ZooDefs.Ids.OPEN_ACL_UNSAFE, 
                CreateMode.PERSISTENT_SEQUENTIAL
            );
            
            log.log(Level.INFO, "{0} created request znode: {1}", new Object[]{myID, path});
            
            String response = "[success:" + message + "]";
            if (json != null) {
                json.put(AVDBClient.Keys.RESPONSE.toString(), response);
                response = json.toString();
            }
            
            this.clientMessenger.send(header.sndr, response.getBytes());
            
        } catch (Exception e) {
            log.log(Level.SEVERE, "{0} error handling client message", myID);
            e.printStackTrace();
        }
    }

    private void processRequests() {
        while (running) {
            try {
                List<String> children = zk.getChildren(REQUESTS_PATH, false);
                Collections.sort(children);
                
                for (String child : children) {
                    long seq = extractSeqNum(child);
                    if (seq > lastExecutedSeq) {
                        try {
                            byte[] data = zk.getData(REQUESTS_PATH + "/" + child, false, null);
                            if (data != null) {
                                String request = new String(data);
                                executeRequest(request);
                                lastExecutedSeq = seq;
                                requestsSinceCheckpoint++;
                                
                                if (requestsSinceCheckpoint >= CHECKPOINT_INTERVAL) {
                                    checkpoint();
                                }
                            }
                        } catch (KeeperException.NoNodeException e) {
                        }
                    }
                }
                
                Thread.sleep(50);
                
            } catch (InterruptedException e) {
                break;
            } catch (Exception e) {
                log.log(Level.WARNING, "{0} error in request processor", myID);
                e.printStackTrace();
            }
        }
    }

    private void executeRequest(String request) {
        try {
            cassandraSession.execute(request);
            log.log(Level.FINE, "{0} executed: {1}", new Object[]{myID, request});
        } catch (Exception e) {
            log.log(Level.WARNING, "{0} failed to execute: {1}", new Object[]{myID, request});
        }
    }

    private long extractSeqNum(String nodeName) {
        String seqStr = nodeName.substring(nodeName.lastIndexOf('-') + 1);
        return Long.parseLong(seqStr);
    }

    private void checkpoint() {
        try {
            JSONObject checkpoint = new JSONObject();
            checkpoint.put("lastSeq", lastExecutedSeq);
            
            JSONArray tableState = new JSONArray();
            for (Row row : cassandraSession.execute("SELECT * FROM " + tableName)) {
                JSONObject rowJson = new JSONObject();
                rowJson.put("id", row.getInt("id"));
                List<Integer> events = row.getList("events", Integer.class);
                rowJson.put("events", new JSONArray(events != null ? events : new ArrayList<>()));
                tableState.put(rowJson);
            }
            checkpoint.put("tableState", tableState);
            
            String checkpointPath = CHECKPOINT_PATH + "/" + myID;
            byte[] data = checkpoint.toString().getBytes();
            
            Stat stat = zk.exists(checkpointPath, false);
            if (stat == null) {
                zk.create(checkpointPath, data, ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
            } else {
                zk.setData(checkpointPath, data, -1);
            }
            
            cleanupOldRequests();
            
            requestsSinceCheckpoint = 0;
            log.log(Level.INFO, "{0} checkpointed at seq={1}", new Object[]{myID, lastExecutedSeq});
            
        } catch (Exception e) {
            log.log(Level.SEVERE, "{0} checkpoint failed", myID);
            e.printStackTrace();
        }
    }

    private void cleanupOldRequests() {
        try {
            List<String> children = zk.getChildren(REQUESTS_PATH, false);
            for (String child : children) {
                long seq = extractSeqNum(child);
                if (seq <= lastExecutedSeq - CHECKPOINT_INTERVAL) {
                    try {
                        zk.delete(REQUESTS_PATH + "/" + child, -1);
                    } catch (KeeperException.NoNodeException e) {
                    }
                }
            }
        } catch (Exception e) {
            log.log(Level.WARNING, "{0} cleanup failed", myID);
        }
    }

    @Override
    public void close() {
        running = false;
        if (executor != null) {
            executor.shutdownNow();
        }
        if (zk != null) {
            try {
                zk.close();
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        }
        if (cassandraSession != null) {
            cassandraSession.close();
        }
        if (cluster != null) {
            cluster.close();
        }
        super.close();
    }

    public static void main(String[] args) throws IOException {
        if (args.length < 2) {
            System.err.println("Usage: MyDBFaultTolerantServerZK <config_file> <node_name>");
            System.exit(1);
        }
        
        String configFile = args[0];
        String nodeName = args[1];
        
        NodeConfig<String> nodeConfig = NodeConfigUtils.getNodeConfigFromFile(
            configFile, 
            ReplicatedServer.SERVER_PREFIX, 
            ReplicatedServer.SERVER_PORT_OFFSET
        );
        
        new MyDBFaultTolerantServerZK(
            nodeConfig, 
            nodeName, 
            new InetSocketAddress("localhost", 9042)
        );
    }
}
