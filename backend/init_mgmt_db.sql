-- 管理数据库 bilibili_mgmt 初始化脚本
-- 这个库由模块4.3（你）完全掌控，不依赖队友

CREATE DATABASE IF NOT EXISTS bilibili_mgmt
  DEFAULT CHARSET utf8mb4
  DEFAULT COLLATE utf8mb4_unicode_ci;

USE bilibili_mgmt;

-- 用户表
CREATE TABLE users (
    id          BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    username    VARCHAR(64)  NOT NULL UNIQUE,
    password_hash VARCHAR(255) NOT NULL,
    up_id       BIGINT UNSIGNED DEFAULT NULL COMMENT '关联的UP主ID，非UP角色为NULL',
    is_active   TINYINT(1)   NOT NULL DEFAULT 1,
    created_at  DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at  DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_up_id (up_id)
) ENGINE=InnoDB;

-- 角色表
CREATE TABLE roles (
    id          INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    name        VARCHAR(32)  NOT NULL UNIQUE COMMENT 'ADMIN/AUDITOR/UP/OPERATOR',
    description VARCHAR(128),
    created_at  DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP
) ENGINE=InnoDB;

-- 权限表
CREATE TABLE permissions (
    id          INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    code        VARCHAR(64)  NOT NULL UNIQUE COMMENT 'user:read / user:create / audit:read 等',
    description VARCHAR(128)
) ENGINE=InnoDB;

-- 用户-角色关联
CREATE TABLE user_roles (
    user_id     BIGINT UNSIGNED NOT NULL,
    role_id     INT UNSIGNED NOT NULL,
    PRIMARY KEY (user_id, role_id),
    FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE,
    FOREIGN KEY (role_id) REFERENCES roles(id) ON DELETE CASCADE
) ENGINE=InnoDB;

-- 角色-权限关联
CREATE TABLE role_permissions (
    role_id       INT UNSIGNED NOT NULL,
    permission_id INT UNSIGNED NOT NULL,
    PRIMARY KEY (role_id, permission_id),
    FOREIGN KEY (role_id) REFERENCES roles(id) ON DELETE CASCADE,
    FOREIGN KEY (permission_id) REFERENCES permissions(id) ON DELETE CASCADE
) ENGINE=InnoDB;

-- 审计日志
CREATE TABLE audit_logs (
    id          BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    user_id     BIGINT UNSIGNED DEFAULT NULL,
    action      VARCHAR(64)  NOT NULL,
    target      VARCHAR(128),
    detail      TEXT,
    ip_address  VARCHAR(45),
    created_at  DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_user (user_id),
    INDEX idx_action (action),
    INDEX idx_created (created_at)
) ENGINE=InnoDB;

-- ===== 初始数据 =====

INSERT INTO roles (name, description) VALUES
    ('ADMIN',    '超级管理员 — 全局管理'),
    ('AUDITOR',  '审计员 — 全平台查看'),
    ('UP',       'UP主 — 仅自有视频数据'),
    ('OPERATOR', '运营 — 旗下UP主数据');

INSERT INTO permissions (code, description) VALUES
    ('user:read',   '查看用户列表'),
    ('user:create', '创建用户'),
    ('user:update', '修改用户状态'),
    ('user:delete', '删除用户'),
    ('role:read',   '查看角色权限'),
    ('audit:read',  '查看审计日志');

-- ADMIN 拥有所有权限
INSERT INTO role_permissions (role_id, permission_id)
SELECT r.id, p.id FROM roles r, permissions p WHERE r.name = 'ADMIN';

-- AUDITOR 可查看所有
INSERT INTO role_permissions (role_id, permission_id)
SELECT r.id, p.id FROM roles r, permissions p
WHERE r.name = 'AUDITOR' AND p.code IN ('user:read', 'role:read', 'audit:read');

-- 默认 ADMIN 账号: 用户名 admin, 密码 admin123
-- 注意: bcrypt hash 由 init 时 Python 脚本动态生成, 此处为占位符
-- smoke_test.py 执行时会自动刷新正确的 hash
INSERT INTO users (username, password_hash) VALUES
    ('admin', '$2b$12$PLACEHOLDER_WILL_BE_UPDATED_BY_SMOKE_TEST');

INSERT INTO user_roles (user_id, role_id)
SELECT u.id, r.id FROM users u, roles r WHERE u.username = 'admin' AND r.name = 'ADMIN';
