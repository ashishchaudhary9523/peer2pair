package com.implementomnidrop.codebase.engine;

import com.google.zxing.BarcodeFormat;
import com.google.zxing.client.j2se.MatrixToImageWriter;
import com.google.zxing.common.BitMatrix;
import com.google.zxing.qrcode.QRCodeWriter;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import javax.jmdns.JmDNS;
import javax.jmdns.ServiceInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.util.Collections;
import java.util.Enumeration;

@Component
@Profile("lan")
public class NetworkInterfaceProbe {
    private static final Logger logger = LoggerFactory.getLogger(NetworkInterfaceProbe.class);

    @Value("${server.port:8443}")
    private int port;

    @Value("${omnidrop.mdns-service-name:roomdrop}")
    private String mdnsName;

    @Value("${omnidrop.mdns-enabled:false}")
    private boolean mdnsEnabled;

    private String activeIp;
    private JmDNS jmDNS;
    private volatile boolean mdnsStarted;

    @PostConstruct
    public void init() {
        activeIp = detectActiveIp();
        if (mdnsEnabled) {
            startMdns();
        }
        
        logger.info("===============================================================");
        logger.info("OmniDrop LAN Mode Active");
        logger.info("Detected IP: {}", activeIp);
        logger.info("HTTPS Join URL: https://{}:{}/#<secret>", activeIp, port);
        logger.info("Local Dashboard: https://127.0.0.1:{}/host", port);
        if (mdnsEnabled) {
            logger.info("mDNS: https://{}.local:{}", mdnsName, port);
        } else {
            logger.info("mDNS: disabled (omnidrop.mdns-enabled=false)");
        }
        logger.info("Note: If on campus/corporate Wi-Fi, ensure AP Isolation is OFF or use a Mobile Hotspot.");
        logger.info("===============================================================");
    }

    private String detectActiveIp() {
        try {
            Enumeration<NetworkInterface> interfaces = NetworkInterface.getNetworkInterfaces();
            for (NetworkInterface ni : Collections.list(interfaces)) {
                if (ni.isLoopback() || !ni.isUp() || ni.isPointToPoint()) continue;
                
                String name = ni.getName().toLowerCase();
                if (name.contains("docker") || name.contains("br-") || name.contains("veth") || 
                    name.contains("virbr") || name.contains("wsl") || name.contains("vboxnet") || 
                    name.contains("vmnet")) continue;

                Enumeration<InetAddress> addresses = ni.getInetAddresses();
                for (InetAddress addr : Collections.list(addresses)) {
                    if (addr.isLinkLocalAddress()) continue;
                    if (addr.getAddress().length == 4) { // IPv4
                        return addr.getHostAddress();
                    }
                }
            }
        } catch (Exception e) {
            logger.error("Failed to probe network interfaces", e);
        }
        return "127.0.0.1";
    }

    private void startMdns() {
        mdnsStarted = true;
        Mono.fromRunnable(() -> {
            try {
                jmDNS = JmDNS.create(InetAddress.getByName(activeIp));
                ServiceInfo serviceInfo = ServiceInfo.create("_roomdrop._tcp.local.", mdnsName, port, "OmniDrop Local Sharing");
                jmDNS.registerService(serviceInfo);
                logger.info("mDNS service registered: {}.local", mdnsName);
            } catch (Exception e) {
                logger.warn("mDNS registration unavailable for {}.local: {} (continuing with HTTPS by IP)",
                        mdnsName, e.getMessage());
            }
        }).subscribeOn(Schedulers.boundedElastic()).subscribe();
    }

    public boolean isMdnsEnabled() {
        return mdnsEnabled;
    }

    public boolean isMdnsStarted() {
        return mdnsStarted;
    }

    @PreDestroy
    public void stop() {
        if (jmDNS != null) {
            try {
                jmDNS.unregisterAllServices();
                jmDNS.close();
            } catch (IOException e) {
                // ignore
            }
        }
    }

    public String getActiveIp() {
        return activeIp;
    }

    public byte[] generateQrCode(String text) {
        try {
            QRCodeWriter qrCodeWriter = new QRCodeWriter();
            BitMatrix bitMatrix = qrCodeWriter.encode(text, BarcodeFormat.QR_CODE, 300, 300);
            ByteArrayOutputStream pngOutputStream = new ByteArrayOutputStream();
            MatrixToImageWriter.writeToStream(bitMatrix, "PNG", pngOutputStream);
            return pngOutputStream.toByteArray();
        } catch (Exception e) {
            logger.error("QR generation failed", e);
            return new byte[0];
        }
    }
}
