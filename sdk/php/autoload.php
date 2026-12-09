<?php

/**
 * deckcore-taskd 官方 PHP SDK 免 Composer 自动加载入口（PHP 7.2 ~ 8.5 兼容，零第三方依赖）。
 *
 * 用法：
 *   require_once '/path/to/deckcore-taskd/sdk/php/autoload.php';
 *   use DeckCore\Taskd\Schedule;
 *   use DeckCore\Taskd\Client;
 */
spl_autoload_register(function ($class) {
    $prefix = 'DeckCore\\Taskd\\';
    $len = strlen($prefix);
    if (strncmp($prefix, $class, $len) !== 0) {
        return;
    }
    $rel = str_replace('\\', '/', substr($class, $len));
    $file = __DIR__ . '/src/' . $rel . '.php';
    if (is_file($file)) {
        require $file;
    }
});
