# Distributed Consensus Sample

## 概要

授業で分散システムについて学習した際に実装した、分散合意アルゴリズムのサンプルプログラムです。

Margo/Mercury RPCを用いて複数ノード間の通信を行い、リーダー選出、投票要求、ハートビート、ログ複製の一部を実装しています。

## 実装内容

このプログラムでは、複数のノードが互いに通信しながら、リーダーを選出し、リーダーから各ノードへログを送信する仕組みを実装しています。

主な実装内容は以下の通りです。

* Follower、Candidate、Leaderの状態管理
* ランダムな選挙タイムアウト
* 投票要求RPCによるリーダー選出
* ハートビート送信
* ログエントリの追加
* ログ複製の一部
* 過半数に基づくコミット処理

## 使用技術

* C
* pthread
* Margo
* Mercury RPC

## ディレクトリ構成

```text
.
├── README.md
├── src
│   └── consensus_node.c
├── Makefile
└── .gitignore
```

## 実行方法

複数のターミナルを開き、それぞれ異なるアドレスを指定してノードを起動します。

```bash
./consensus_node <my_address> <peer_address1> <peer_address2> ...
```

例：

```bash
./consensus_node na+sm://node1 na+sm://node2 na+sm://node3
./consensus_node na+sm://node2 na+sm://node1 na+sm://node3
./consensus_node na+sm://node3 na+sm://node1 na+sm://node2
```

## 注意

このコードは授業での学習を目的として実装した簡易的なサンプルです。実運用を想定した完全な分散合意アルゴリズムの実装ではありません。

