CREATE DATABASE IF NOT EXISTS demo_source;
CREATE DATABASE IF NOT EXISTS syncpulse_meta;
CREATE TABLE demo_source.orders (
  id INT PRIMARY KEY AUTO_INCREMENT,
  customer_name VARCHAR(120) NOT NULL,
  product_name VARCHAR(160) NOT NULL,
  status ENUM('pending','shipped','delivered') NOT NULL DEFAULT 'pending',
  updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)
) ENGINE=InnoDB;
CREATE TABLE syncpulse_meta.change_events (
  seq BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  event_id VARCHAR(255) NOT NULL UNIQUE,
  operation ENUM('INSERT','UPDATE','DELETE') NOT NULL,
  record_id INT NOT NULL,
  old_data JSON,
  new_data JSON,
  changed_fields JSON NOT NULL,
  source_timestamp DATETIME NOT NULL,
  captured_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  INDEX (record_id, seq),
  INDEX (operation, seq),
  INDEX (captured_at)
) ENGINE=InnoDB;
CREATE TABLE syncpulse_meta.cdc_checkpoints (
  source_id VARCHAR(64) PRIMARY KEY,
  server_uuid CHAR(36) NOT NULL,
  log_file VARCHAR(255) NOT NULL,
  log_pos BIGINT UNSIGNED NOT NULL,
  seq BIGINT UNSIGNED NOT NULL DEFAULT 0
) ENGINE=InnoDB;
CREATE TABLE syncpulse_meta.order_snapshot (
  id INT PRIMARY KEY,
  row_data JSON NOT NULL
) ENGINE=InnoDB;
INSERT INTO demo_source.orders (customer_name,product_name,status) VALUES
  ('Ananya Sharma','Wireless Keyboard','pending'),
  ('Arjun Mehta','USB-C Dock','shipped'),
  ('Meera Iyer','Studio Headphones','delivered'),
  ('Aarav Patel','Mechanical Mouse','pending'),
  ('Kavya Rao','Laptop Stand','shipped'),
  ('Vikram Singh','Portable SSD','pending'),
  ('Priya Nair','Desk Lamp','delivered'),
  ('Rohan Das','Webcam Pro','pending');
UPDATE demo_source.orders SET status='shipped' WHERE id IN (1,6);
UPDATE demo_source.orders SET status='delivered' WHERE id IN (1,2,5);
DELETE FROM demo_source.orders WHERE id=8;
