package io.nidhogg.webhook;

import java.io.*;
import java.net.URI;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.channels.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import static java.nio.file.StandardOpenOption.*;
import static java.nio.file.StandardCopyOption.*;

/** Single-owner durable outbox. Only operator-configured HTTPS destinations are permitted. */
public final class WebhookService implements AutoCloseable {
    public record Destination(URI uri,byte[] secret){
        public Destination { Objects.requireNonNull(uri);secret=secret.clone();if(!"https".equals(uri.getScheme())||uri.getHost()==null||uri.getUserInfo()!=null||uri.getFragment()!=null||secret.length<32)throw new IllegalArgumentException("HTTPS URI and >=32-byte secret required"); }
        @Override public byte[] secret(){return secret.clone();}
    }
    public enum State { PENDING, DELIVERED, DEAD }
    public record Event(String id,String destination,String body,int attempts,int maxAttempts,long nextAt,State state,int status) {}
    private static final int MAX_EVENTS=10000, MAX_BODY=64*1024;
    private final Path root;private final Map<String,Destination> targets;private final FileChannel channel;private final FileLock lock;
    private final HttpClient client=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).followRedirects(HttpClient.Redirect.NEVER).build();
    private final ScheduledExecutorService worker=Executors.newSingleThreadScheduledExecutor();private boolean closed,started;private volatile IOException lastError;
    public WebhookService(Path root,Map<String,Destination> targets)throws IOException {
        this.targets=Map.copyOf(targets);for(String k:targets.keySet())validateId(k);Files.createDirectories(root);this.root=root.toRealPath();channel=FileChannel.open(this.root.resolve("owner.lock"),CREATE,WRITE);FileLock l=null;
        try{l=channel.tryLock();if(l==null)throw new IOException("Outbox already open");}catch(IOException|RuntimeException e){channel.close();throw e;}lock=l;
    }
    private static void validateId(String id){if(id==null||!id.matches("[A-Za-z0-9_-]{1,100}"))throw new IllegalArgumentException("Invalid identifier");}
    private void open(){if(closed)throw new IllegalStateException("Outbox closed");}
    private Path path(String id){validateId(id);return root.resolve(id+".event");}
    public synchronized Event enqueue(String id,String target,String body,int maxAttempts)throws IOException {
        open();validateId(id);if(!targets.containsKey(target))throw new IllegalArgumentException("Destination not allowed");if(body==null||body.getBytes(StandardCharsets.UTF_8).length>MAX_BODY||maxAttempts<1||maxAttempts>20)throw new IllegalArgumentException("Invalid body or attempt limit");
        if(Files.exists(path(id))){Event old=read(path(id));if(!old.destination.equals(target)||!old.body.equals(body)||old.maxAttempts!=maxAttempts)throw new IllegalArgumentException("Conflicting event id");return old;}
        try(var paths=Files.list(root)){if(paths.filter(p->p.getFileName().toString().endsWith(".event")).limit(MAX_EVENTS).count()>=MAX_EVENTS)throw new IOException("Outbox full");}
        Event e=new Event(id,target,body,0,maxAttempts,System.currentTimeMillis(),State.PENDING,0);save(e);return e;
    }
    public synchronized List<Event> history()throws IOException {open();try(var ps=Files.list(root)){var result=new ArrayList<Event>();for(Path p:ps.filter(x->x.getFileName().toString().endsWith(".event")).sorted().toList())result.add(read(p));return List.copyOf(result);}}
    public static String signature(byte[] secret,String id,long timestamp,String body){try{Mac mac=Mac.getInstance("HmacSHA256");mac.init(new SecretKeySpec(secret,"HmacSHA256"));return HexFormat.of().formatHex(mac.doFinal((id+"\n"+timestamp+"\n"+body).getBytes(StandardCharsets.UTF_8)));}catch(java.security.GeneralSecurityException e){throw new IllegalStateException(e);}}
    /** Execute at most one due delivery, serially. A crash after remote acceptance may duplicate delivery. */
    public synchronized boolean dispatchOne()throws IOException,InterruptedException {
        open();long now=System.currentTimeMillis();for(Event e:history()){
            if(e.state!=State.PENDING||e.nextAt>now)continue;Destination d=targets.get(e.destination);
            if(d==null||e.attempts>=e.maxAttempts){save(new Event(e.id,e.destination,e.body,e.attempts,e.maxAttempts,0,State.DEAD,e.status));return true;}
            int attempt=e.attempts+1;long delay=Math.min(3600000L,1000L<<Math.min(20,attempt-1));
            // Persist reservation before sending. No network request if durable state cannot be written.
            Event reserved=new Event(e.id,e.destination,e.body,attempt,e.maxAttempts,now+delay,State.PENDING,0);save(reserved);
            long timestamp=System.currentTimeMillis()/1000;int status=0;boolean retry=true;State state=State.PENDING;
            try{var request=HttpRequest.newBuilder(d.uri).timeout(Duration.ofSeconds(15)).header("Content-Type","application/json; charset=utf-8").header("X-Event-Id",e.id).header("X-Event-Timestamp",Long.toString(timestamp)).header("X-Event-Signature","sha256="+signature(d.secret,e.id,timestamp,e.body)).POST(HttpRequest.BodyPublishers.ofString(e.body,StandardCharsets.UTF_8)).build();
                var response=client.send(request,HttpResponse.BodyHandlers.ofInputStream());status=response.statusCode();try(var ignored=response.body()){}catch(IOException ignored){};
                if(status>=200&&status<300)state=State.DELIVERED;else retry=status==408||status==429||status>=500&&status<600;
            }catch(IOException ex){/* network failure: retry */}
            if(state!=State.DELIVERED&&(!retry||attempt>=e.maxAttempts))state=State.DEAD;
            save(new Event(e.id,e.destination,e.body,attempt,e.maxAttempts,state==State.PENDING?System.currentTimeMillis()+delay:0,state,status));return true;
        }return false;
    }
    public synchronized void start(){open();if(started)return;started=true;worker.scheduleWithFixedDelay(()->{try{dispatchOne();lastError=null;}catch(IOException e){lastError=e;}catch(InterruptedException e){Thread.currentThread().interrupt();}},0,250,TimeUnit.MILLISECONDS);}
    public Optional<IOException> lastError(){return Optional.ofNullable(lastError);}
    private Event read(Path p)throws IOException {if(Files.size(p)>MAX_BODY+4096)throw new IOException("Oversized event");try(var in=new DataInputStream(Files.newInputStream(p))){if(in.readInt()!=0x57484231)throw new IOException("Invalid event format");String id=in.readUTF(),target=in.readUTF();int length=in.readInt();if(length<0||length>MAX_BODY)throw new IOException("Invalid body size");byte[] data=in.readNBytes(length);if(data.length!=length)throw new EOFException();String body=new String(data,StandardCharsets.UTF_8);Event e=new Event(id,target,body,in.readInt(),in.readInt(),in.readLong(),State.valueOf(in.readUTF()),in.readInt());if(!p.equals(path(id))||!Arrays.equals(data,body.getBytes(StandardCharsets.UTF_8))||e.maxAttempts<1||e.maxAttempts>20||e.attempts<0||e.attempts>e.maxAttempts||in.read()!=-1)throw new IOException("Invalid event record");return e;}catch(RuntimeException e){throw new IOException("Invalid event record",e);}}
    private void save(Event e)throws IOException {Path tmp=Files.createTempFile(root,"event-",".tmp");try{try(var ch=FileChannel.open(tmp,WRITE);var out=new DataOutputStream(Channels.newOutputStream(ch))){byte[] body=e.body.getBytes(StandardCharsets.UTF_8);out.writeInt(0x57484231);out.writeUTF(e.id);out.writeUTF(e.destination);out.writeInt(body.length);out.write(body);out.writeInt(e.attempts);out.writeInt(e.maxAttempts);out.writeLong(e.nextAt);out.writeUTF(e.state.name());out.writeInt(e.status);out.flush();ch.force(true);}Files.move(tmp,path(e.id),ATOMIC_MOVE,REPLACE_EXISTING);try(var dir=FileChannel.open(root,READ)){dir.force(true);}catch(IOException|UnsupportedOperationException|SecurityException ignored){}}finally{Files.deleteIfExists(tmp);}}
    public void close()throws IOException {worker.shutdownNow();synchronized(this){if(!closed){closed=true;try{lock.release();}finally{channel.close();}}}}
}
