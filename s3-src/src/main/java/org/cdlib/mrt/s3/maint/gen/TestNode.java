/*
 * To change this license header, choose License Headers in Project Properties.
 * To change this template file, choose Tools | Templates
 * and open the template in the editor.
 */
package org.cdlib.mrt.s3.maint.gen;
import org.cdlib.mrt.s3v2.test.*;
import org.cdlib.mrt.s3.test.s3tos3.*;
import org.cdlib.mrt.s3.staging.action.*;
import org.cdlib.mrt.s3.tools.*;
import java.io.File;
import java.io.FileInputStream;
import java.io.InputStream;
import java.io.ByteArrayInputStream;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Set;
import java.security.MessageDigest;
import java.util.Properties;
import org.cdlib.mrt.cloud.object.StateHandler;
import org.cdlib.mrt.cloud.object.StatusHandler;
import org.cdlib.mrt.utility.*;
import org.cdlib.mrt.s3.service.CloudStoreInf;
import org.cdlib.mrt.s3.tools.S3Reader;
import org.cdlib.mrt.s3.service.NodeIO;
import static org.cdlib.mrt.s3.test.TestNodeIOStatus.testScan;
import org.cdlib.mrt.s3.tools.ChecksumHandler;
import static org.cdlib.mrt.utility.MessageDigestValue.getAlgorithm;
import org.cdlib.mrt.s3.service.CloudResponse;
import org.cdlib.mrt.utility.Checksums;
import org.cdlib.mrt.s3v2.aws.AWSS3V2Cloud;

import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.util.HexFormat;
/**
 *
 * @author replic
 */
public class TestNode {
    protected NodeIO nodeIO = null;
    protected String yamlName = null;
    protected LoggerInf logger = new TFileLogger("jtest", 50, 50);
    
    protected static String [] digestTypesS = {"md5", "sha256"};
    protected static String fileBase = "/mnt/efs/dloy/tasks/audit/gen/data/";
    protected static Integer sizeChecksumBuffer = 16000000;
    protected LinkedHashList<String, TestResult> results = null;
    TestContent s6K =  buildTestContent("s6K",
        9501,
        "ark:/13030/c8028pn1|1|producer/c8028pn1.mets.xml",
        6030L,
        "6985f62f1aa5724609d1c88ac457ce77257d717efae698f4c70bfd1c4797b91e"
    );
    TestContent s6M =  buildTestContent("s6M",
        9501,
        "ark:/13030/m50k26vp|1|producer/781292960.pdf",
        6043096L,
        "1775471a380d5b17c1dd2d5fe32af95eb8c2aeb711ffe6ae19f0739dcddc3c79"
    );
    TestContent s600M =  buildTestContent("s600M",
        9501,
        "ark:/13030/m50g3hdx|1|producer/LCD11008_02.aif",
        602722980L,
        "85ad096033e03cfeef7ab22f3333601c55fe91a31ab9c242924542d96c21e58b"
    );
    TestContent s6G =  buildTestContent("s6G",
        9501,
        "ark:/13030/m5dz0c7f|5|producer/AS136-014-M.mp4",
        6053716977L,
        "8728c4b7f0b0452591a2a4e8fd6af0fb80172f1ed2905bc7b14311d61f60260a"
    );
    TestContent szero =  buildTestContent("szero",
        9501,
        "ark:/13030/m56h4t8f|1|producer/MS 27.txt",
        0L,
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
    
    public TestNode(String yamlName)
        throws TException
    {
        
            this.yamlName = yamlName;
            nodeIO = NodeIO.getNodeIOConfig(yamlName, logger) ;
            validateNodeIO();
    }
    
    public static void main(String[] args) {
        LoggerInf logger = new TFileLogger("jtest", 50, 50);
        String yamlName = "jar:nodes-genenv"; 
        try {
            TestNode tss = new TestNode(yamlName);
            doTest(tss, tss.szero);
            doTest(tss, tss.s6K);
            doTest(tss, tss.s6M);
            doTest(tss, tss.s600M);
            doTest(tss, tss.s6G);

         } catch (TException tex) {
            tex.printStackTrace();
        } catch (Exception ex) {
            ex.printStackTrace();;
        }
    }
    
    public static void doTest(TestNode tss, TestContent test) {
        LoggerInf logger = new TFileLogger("jtest", 50, 50);
        String yamlName = "jar:nodes-gen"; 
        try {
            System.out.println("\n*******************************");
            System.out.println(test.name);
            System.out.println("*******************************");
            tss.testCopy(2002, test);
            tss.testCopy(5002, test);
            
            tss.testCopy(9502, test);
            tss.testCopy(8003, test);
            tss.testCopy(8013, test);
            tss.testCopy(7502, test);
            
            System.out.println("*******************************");

         } catch (TException tex) {
            tex.printStackTrace();
        } catch (Exception ex) {
            ex.printStackTrace();;
        }
    }
    protected void addResult(String name, long size, String sha256, long startMs)
        throws TException
    {
        long opTime = System.currentTimeMillis() - startMs;
        TestResult current = new TestResult( name, size, sha256, opTime);
        results.put(name, current);
        if (false) System.out.println("***addResult-"
                + " - name=" + name
                + " - size=" + size
                + " - sha256=" + sha256
                + " - opTime=" + opTime
        );
    }
    
    public void validateNodeIO() 
        throws TException
    {
            ArrayList<NodeIO.AccessNode> accessNodes = nodeIO.getAccessNodesList();
            int keyCnt = 1;
            for (NodeIO.AccessNode accessNode : accessNodes)
            {
                CloudStoreInf service = accessNode.service;
                String container = accessNode.container;
                StateHandler.RetState retstate = service.getState(container);
                System.out.println(retstate.dumpline("\nNode:" + accessNode.nodeNumber) + " - mode:" + accessNode.accessMode
                );
            }
            
    }
    
    public boolean testCopy(long toNode, TestContent test)
        throws TException
    {
        results = new LinkedHashList<>();
        NodeIO.AccessNode accessNode = null;
        CloudStoreInf toService = null;
        String toBucket = null;
        String name = test.name;
        boolean match = false;
        File downTemp = new File(fileBase + "temp.txt");
        
            
        try {
            
            long beginMs =  System.currentTimeMillis();
            //long startMs = System.currentTimeMillis();
            addResult("test", test.size, test.digest, beginMs);
            
            accessNode = nodeIO.getAccessNode(toNode);
            toService = accessNode.service;
            toBucket = accessNode.container;
            String toKey = "test-" + name;
            String toMsg = " - toNode:" + toNode + " - toBucket:" + toBucket + " - toKey:" + toKey;
            
            File inputFile = new File(fileBase + name);
            
            if (false) System.out.println("\n*** testCopy ***"
                    + " toNode=" + toNode
                    + " toBucket=" + toBucket
                    + " toKey=" + toKey
                    + " name=" + name
                    + " test.key=" + test.key
                    + " test.digest=" + test.digest
                    + " test.size=" + test.size
            );
            beginMs =  System.currentTimeMillis();
            delete(toService, toBucket, toKey);
            
            addResult("initDelete", test.size, test.digest, beginMs);
            
            long endInitDeleteMs = System.currentTimeMillis();
            if (false) return true;
            
            beginMs =  System.currentTimeMillis();
            CloudResponse response = toService.putObject(toBucket, toKey, inputFile);
            
            Exception putException = response.getException();
            if (putException != null) {
                throw putException;
            }
            addResult("put", test.size, test.digest, beginMs);
            
            if (false) return true;
            String checksumType = "sha256";
            String [] types = new String[1];
            types[0] = checksumType;

            beginMs =  System.currentTimeMillis();
            CloudChecksum cc = CloudChecksum.getChecksums(types, toService, toBucket, toKey, sizeChecksumBuffer);
            addResult("metaChecksum", cc.getMetaObjectSize(), cc.getMetaSha256(), beginMs);
            validate(toMsg, "metaChecksum");
            
            beginMs =  System.currentTimeMillis();
            cc.processOriginal();
            String buildSha256 = cc.getChecksum("sha256");
            addResult("pOrigin", cc.getInputSize(), buildSha256, beginMs);
            validate(toMsg, "pOrigin");
            
            beginMs =  System.currentTimeMillis();
            cc.process();
            String procSha256 = cc.getChecksum("sha256");
            addResult("process", cc.getInputSize(), procSha256, beginMs);
            validate(toMsg, "process");
            
            if (false) return true;
            // new
            beginMs =  System.currentTimeMillis();
            AWSS3V2Cloud toAwsService = (AWSS3V2Cloud)toService;
            S3Client s3Client = toAwsService.getS3Client();
            //String sha256 = computeSha256Stream( s3Client, toBucket, toKey);
            //addResult("compute256", cc.getInputSize(), sha256, beginMs);
            runComputeSha256Stream( s3Client, toBucket, toKey);
            validate(toMsg, "compute256");
            
            // download
            beginMs =  System.currentTimeMillis();
            toService.getObject(toBucket, toKey, downTemp, response);
            Exception getException = response.getException();
            if (getException != null) {
                throw getException;
            }
            String getSha256 = response.getSha256();
            long getSize = response.getStorageSize();
            addResult("getObject", downTemp.length(), getSha256, beginMs);
            
            
            beginMs =  System.currentTimeMillis();
            Checksums fileChecksums = Checksums.getChecksums(types, downTemp); 
            
            String fileDigest = fileChecksums.getChecksum("sha256");
            addResult("fileChecksum", downTemp.length(), fileDigest, beginMs);
            validate(toMsg, "fileChecksum");
            
            if (false) return true;
            beginMs =  System.currentTimeMillis();
            delete(toService, toBucket, toKey);
            downTemp.delete();
            addResult("finalDelete", test.size, test.digest, beginMs);
            
            dumpTestResults("**FINAL***\n" + toMsg);
            return true;
            
        } catch (TException tex) {
            System.out.println("TException:" + tex);
            tex.printStackTrace();
            throw tex;
                 
            
        } catch (Exception ex) {
            System.out.println("TException:" + ex);
            ex.printStackTrace();
            throw new TException(ex);
        }
    }
    
    public void dumpTestResults(String msg)
        throws TException
    {
        System.out.println("\n---------------------------\ndumpTestResults:" + msg);
        Set<String> retultKeys = results.keySet();
        
        for (String resultKey : retultKeys) {
            TestResult result = results.getFirstElement(resultKey);
            System.out.println(result.dump(resultKey));
        }
        System.out.println("\n---------------------------\n");
    }
    
    protected void validate(String toMsg, String toValidate)
        throws TException
    {
        try {
            TestResult test = results.getFirstElement("test");
            TestResult to = results.getFirstElement(toValidate);
            if (test.size != to.size) {
                throw new TException.INVALID_DATA_FORMAT("Validate size Exception:" + toValidate + toMsg
                        + " - test.size=" + test.size
                        + " - to.size=" + to.size
                );
            }
            if (!test.sha256.equals(to.sha256)) {
                throw new TException.INVALID_DATA_FORMAT("Validate sha256 Exception:" + toValidate + toMsg
                        + " - test.sha256=" + test.size
                        + " - to.sha256=" + to.size
                );
            }
        } catch (TException tex) {
            System.out.println("TException:" + tex);
            tex.printStackTrace();
            throw tex;
                 
            
        } catch (Exception ex) {
            System.out.println("TException:" + ex);
            ex.printStackTrace();
            throw new TException(ex);
        }
    }
    
    public static void delete(CloudStoreInf service, String bucket, String key)
        throws TException
    {
        try {
            long startMs = System.currentTimeMillis();
            CloudResponse response = service.deleteObject(bucket, key);
            long endDeleteMs = System.currentTimeMillis();
            Exception deleteException = response.getException();
            if (deleteException != null) {
                throw deleteException;
            }
            if (false) System.out.println("delete(" + (endDeleteMs - startMs) + "):"
                    + " - bucket=" + bucket
                    + " - key=" + key
            );
        } catch (TException tex) {
            System.out.println("TException:" + tex);
            tex.printStackTrace();
            throw tex;
                 
            
        } catch (Exception ex) {
            System.out.println("TException:" + ex);
            ex.printStackTrace();
            throw new TException(ex);
        }
    }
    public void testMetaSimple(long node, TestContent test)
        throws TException
    {
        NodeIO.AccessNode accessNode = null;
        CloudStoreInf service = null;
        String bucket = null;
        boolean match = false;
        try {
            accessNode = nodeIO.getAccessNode(node);
            service = accessNode.service;
            bucket = accessNode.container;
            System.out.println("***testMetaSimple:"
                    + " - node=" + node
                    + " - bucket=" + bucket
                    + " - key=" + test.key
            );
            long startMs = System.currentTimeMillis();
            Properties prop = service.getObjectMeta(bucket, test.key);
            long testMs = System.currentTimeMillis() - startMs;
            if ((prop != null) && (prop.size() > 0)) {
                System.out.println("time=" + testMs + " - " + PropertiesUtil.dumpProperties("test", prop));
            } else {
                System.out.println("testMetaSimple fail:" + testMs);
            }
        } catch (TException tex) {
            System.out.println("TException:" + tex);
            tex.printStackTrace();
            throw tex;
                 
            
        } catch (Exception ex) {
            System.out.println("TException:" + ex);
            ex.printStackTrace();
            throw new TException(ex);
        }
    }
    
    
    public TestContent buildTestContent(String name, long fromNode, String key, Long size, String digest)
    {
        return new TestContent(name, fromNode, key, size, digest);
    }
    

    public String computeSha256Stream(S3Client s3Client, String bucket, String key) throws Exception {
        GetObjectRequest request = GetObjectRequest.builder()
                .bucket(bucket)
                .key(key)
                .build();

        MessageDigest digest = MessageDigest.getInstance("SHA-256");

        try (ResponseInputStream<GetObjectResponse> s3Stream = s3Client.getObject(request);
             DigestInputStream digestStream = new DigestInputStream(s3Stream, digest)) {

            // Drain the stream in 8KB chunks without storing the file in memory
            byte[] buffer = new byte[8192];
            while (digestStream.read(buffer) != -1) {
                // DigestInputStream updates the MessageDigest automatically
            }
        }

        // Returns lowercase hex string (Java 17+)
        return HexFormat.of().formatHex(digest.digest());
    }
    

    public void runComputeSha256Stream(S3Client s3Client, String bucket, String key) throws Exception {
        int bufSize = 65536;
        GetObjectRequest request = GetObjectRequest.builder()
                .bucket(bucket)
                .key(key)
                .build();

        long beginMs =  System.currentTimeMillis();
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        long fullLen = 0;
        try (ResponseInputStream<GetObjectResponse> s3Stream = s3Client.getObject(request);
             DigestInputStream digestStream = new DigestInputStream(s3Stream, digest)) {

            // Drain the stream in 8KB chunks without storing the file in memory
            byte[] buffer = new byte[bufSize];
            while (true) {
                int rLen = digestStream.read(buffer);
                if (rLen == -1) break;
                fullLen += rLen;
                // DigestInputStream updates the MessageDigest automatically
            }
            String sha256Digest = HexFormat.of().formatHex(digest.digest());
            addResult("compute256", fullLen, sha256Digest, beginMs);
        }
        
    }

    public static class TestContent {
        public String name = null;
        public long fromNode = 0;
        public String key = null;
        public long size = -1;
        public String digest = null;
        
        public TestContent(String name, long fromNode, String key, Long size, String digest) 
        {
            this.name = name;
            this.fromNode = fromNode;
            this.key = key;
            this.size = size;
            this.digest = digest;
        }
    }
    
    public static class TestResult {
        public String name = null;
        public long size = 0;
        public String sha256 = null;
        public long timeMs = -1;
        
        public TestResult(String name, long size, String sha256, long timeMs) 
        {
            this.name = name;
            this.size = size;
            this.sha256 = sha256;
            this.timeMs = timeMs;
        }
        
        public String dump(String header)
        {
            String padhead = String.format("%-15s", header);
            String padTime = String.format("%8d", timeMs);
            String msg = padhead 
                //    + " - name:" + name
                    + " - timeMs:" + padTime
                    + " - size:" + size
                    + " - sha256:" + sha256
                    ;
            return msg;
        }
    }
}
