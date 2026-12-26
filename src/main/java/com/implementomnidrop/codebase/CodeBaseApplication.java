package com.implementomnidrop.codebase;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.core.env.SimpleCommandLinePropertySource;
import java.util.HashMap;
import java.util.Map;

@SpringBootApplication
public class CodeBaseApplication {
    private static final Logger logger = LoggerFactory.getLogger(CodeBaseApplication.class);

    public static void main(String[] args) {
        SimpleCommandLinePropertySource ps = new SimpleCommandLinePropertySource(args);
        String mode = ps.getProperty("mode");
        if (mode == null) {
            mode = "lan";
        }

        SpringApplication app = new SpringApplication(CodeBaseApplication.class);
        
        Map<String, Object> defProperties = new HashMap<>();
        defProperties.put("spring.profiles.active", mode);
        app.setDefaultProperties(defProperties);

        app.run(args);
        
        if ("lan".equals(mode)) {
            logger.info("OmniDrop started in LAN mode.");
        } else {
            logger.info("OmniDrop started in SIGNALING mode.");
        }
    }
}
