"""Test Java hors ligne avec une doublure limitée à send() et Future.get()."""
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


class PublisherTest(unittest.TestCase):
    @unittest.skipUnless(shutil.which("javac") and shutil.which("java"),"JDK requis")
    def test_publish(self):
        record="""package org.apache.kafka.clients.producer;
public class ProducerRecord {
    public String topic,key,value;
    public ProducerRecord(String t,String k,String v){topic=t;key=k;value=v;}
}"""
        producer="""package org.apache.kafka.clients.producer;
import java.util.*;
import java.util.concurrent.*;
public class KafkaProducer {
    public List<ProducerRecord> records=new ArrayList<>();
    public boolean fail=false;
    public Future<Void> send(ProducerRecord row){
        records.add(row);
        CompletableFuture<Void> f=new CompletableFuture<>();
        if(fail && records.size()==2) f.completeExceptionally(new Exception("ack"));
        else f.complete(null);
        return f;
    }
}"""
        test=r'''import org.apache.kafka.clients.producer.*;
public class Check {
    public static void main(String[] args) throws Exception {
        AlertBatch batch=new AlertBatch();
        KafkaProducer producer=new KafkaProducer();
        String body="eAkx\t{\"id\":1}\nw4kKMg==\t{\"id\":2}";
        if(batch.publish(producer,"demo",body)!=2) throw new AssertionError();
        ProducerRecord first=producer.records.get(0), second=producer.records.get(1);
        if(!"x\t1".equals(first.key) || !"É\n2".equals(second.key) ||
           !"demo".equals(second.topic) || !"{\"id\":2}".equals(second.value))
            throw new AssertionError();
        producer.records.clear();
        producer.fail=true;
        try {batch.publish(producer,"demo",body);throw new AssertionError();}
        catch(java.util.concurrent.ExecutionException expected) {}
    }
}'''
        with tempfile.TemporaryDirectory() as tmp:
            for name,src in (("ProducerRecord",record),("KafkaProducer",producer),("Check",test)):
                (Path(tmp)/(name+".java")).write_text(src,encoding="utf8")
            source=Path(__file__).resolve().with_name("AlertBatch.java")
            # Toutes les sources sont explicites. Empêcher javac 11 de relire les
            # doublures Kafka à la racine comme des classes sans package.
            subprocess.run(["javac","-encoding","UTF-8","-sourcepath","","-d",tmp,str(source),
                            "ProducerRecord.java","KafkaProducer.java","Check.java"],
                           cwd=tmp,check=True,timeout=30)
            subprocess.run(["java","-cp",tmp,"Check"],cwd=tmp,check=True,timeout=15)
