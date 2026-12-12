package io.nidhogg.webhook;
import java.net.URI;
import java.nio.file.Path;
import java.util.*;
public class Main {
    public static void main(String[] args)throws Exception {
        if(args.length<2){System.out.println("Usage: java -jar dist/app.jar SPOOL list|send|enqueue ID JSON; set WEBHOOK_URL and WEBHOOK_SECRET_BASE64");return;}
        var uri=URI.create(Objects.requireNonNull(System.getenv("WEBHOOK_URL"),"WEBHOOK_URL"));byte[] key=Base64.getDecoder().decode(Objects.requireNonNull(System.getenv("WEBHOOK_SECRET_BASE64"),"WEBHOOK_SECRET_BASE64"));
        try(var service=new WebhookService(Path.of(args[0]),Map.of("default",new WebhookService.Destination(uri,key)))){
            switch(args[1]){case "list" -> service.history().forEach(e->System.out.println(e.id()+" "+e.state()+" attempts="+e.attempts()+" status="+e.status()));case "send" -> System.out.println(service.dispatchOne());case "enqueue" -> {if(args.length!=4)throw new IllegalArgumentException("enqueue ID JSON");System.out.println(service.enqueue(args[2],"default",args[3],5).id());}default -> throw new IllegalArgumentException("Unknown command");}
        }
    }
}
