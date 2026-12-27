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
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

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

    @Value("${omnidrop.lan-bind-ip:}")
    private String configuredIp;

    private String activeIp;
    private String selectionReason;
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
        logger.info("Interface selection: {}", selectionReason);
        logger.info("Note: If on campus/corporate Wi-Fi, ensure AP Isolation is OFF or use a Mobile Hotspot.");
        logger.info("===============================================================");
    }

    private record Candidate(String ip, String iface, int score) {}

    private static boolean isVirtualInterface(String name) {
        return name.contains("docker") || name.contains("br-") || name.contains("veth")
                || name.contains("virbr") || name.contains("wsl") || name.contains("vboxnet")
                || name.contains("vmnet") || name.contains("utun") || name.contains("tun");
    }

    private static int scoreCandidate(String name, String ip) {
        int score = 0;
        String lower = name.toLowerCase();
        // Prefer physical Wi-Fi / Ethernet over virtual or unknown interfaces
        if (lower.contains("wi-fi") || lower.contains("wlan") || lower.contains("en0") || lower.contains("eth0")) {
            score += 50;
        }
        if (lower.contains("en") && !lower.contains("docker")) score += 20;
        // Prefer RFC1918 private LAN ranges (typical Wi-Fi/hotspot)
        if (ip.startsWith("192.168.") || ip.matches("^10\\..*") || ip.matches("^172\\.(1[6-9]|2\\d|3[01])\\..*")) {
            score += 30;
        }
        if (ip.equals("127.0.0.1")) score -= 100;
        if (isVirtualInterface(lower)) score -= 80;
        return score;
    }

    private List<Candidate> collectCandidates() {
        List<Candidate> candidates = new ArrayList<>();
        try {
            Enumeration<NetworkInterface> interfaces = NetworkInterface.getNetworkInterfaces();
            for (NetworkInterface ni : Collections.list(interfaces)) {
                if (!ni.isUp()) continue;
                String name = ni.getName();
                for (InetAddress addr : Collections.list(ni.getInetAddresses())) {
                    if (addr.getAddress().length != 4 || addr.isLinkLocalAddress()) continue;
                    String ip = addr.getHostAddress();
                    candidates.add(new Candidate(ip, name, scoreCandidate(name, ip)));
                }
            }
        } catch (Exception e) {
            logger.error("Failed to probe network interfaces", e);
        }
        candidates.sort((a, b) -> Integer.compare(b.score(), a.score()));
        return candidates;
    }

    private String detectActiveIp() {
        List<Candidate> candidates = collectCandidates();
        if (configuredIp != null && !configuredIp.isBlank()) {
            String wanted = configuredIp.trim();
            for (Candidate c : candidates) {
                if (c.ip().equals(wanted)) {
                    selectionReason = "Manually configured via omnidrop.lan-bind-ip (" + c.iface() + ")";
                    return wanted;
                }
            }
            logger.warn("Configured omnidrop.lan-bind-ip={} is not a local IPv4 address; falling back to auto-selection", wanted);
        }
        for (Candidate c : candidates) {
            if (!c.ip().equals("127.0.0.1")) {
                selectionReason = "Auto-selected highest-ranked non-loopback IPv4 (" + c.iface()
                        + ", score " + c.score() + ")";
                return c.ip();
            }
        }
        selectionReason = "No non-loopback IPv4 interface found; falling back to 127.0.0.1 (local testing only)";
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

    public String getSelectionReason() {
        return selectionReason;
    }

    public Map<String, Object> getDiagnostics() {
        List<Candidate> ranked = collectCandidates();
        List<Map<String, Object>> candidates = new ArrayList<>();
        for (Candidate c : ranked) {
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("interface", c.iface());
            entry.put("address", c.ip());
            entry.put("loopback", c.ip().equals("127.0.0.1"));
            entry.put("selected", c.ip().equals(activeIp));
            entry.put("score", c.score());
            candidates.add(entry);
        }
        List<String> nonLoopbackIps = ranked.stream()
                .map(Candidate::ip)
                .filter(ip -> !ip.equals("127.0.0.1"))
                .distinct()
                .toList();

        Map<String, Object> diag = new LinkedHashMap<>();
        diag.put("mode", "lan");
        diag.put("activeIp", activeIp);
        diag.put("candidateIps", nonLoopbackIps);
        diag.put("selectionReason", selectionReason);
        diag.put("port", port);
        diag.put("mdnsEnabled", mdnsEnabled);
        diag.put("mdnsStarted", mdnsStarted);
        diag.put("mdnsHost", mdnsName + ".local");
        diag.put("interfaces", candidates);
        diag.put("notes", List.of(
                "LAN mode works without internet, STUN, TURN, or DNS.",
                "If receivers cannot reach https://" + activeIp + ":" + port + ", try another candidate IP or check router AP/client isolation, host firewall rules for TCP " + port + ", or switch to a phone hotspot.",
                "Ephemeral self-signed TLS certificates are generated per restart and require accepting the browser warning on receivers.",
                "LAN host dashboard is restricted to loopback; receivers join only via HTTPS and a rotating 4-digit PIN plus the 256-bit #secret from the QR."
        ));
        return diag;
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
