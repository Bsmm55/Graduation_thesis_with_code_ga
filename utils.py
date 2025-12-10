import random
import matplotlib.pyplot as plt
import networkx as nx
import json
from task import Task
from module import Module
import pandas as pd
import json

def generate_random_modules(num_modules, num_types=3, max_ports=3, time_range=(1, 5)):
    """
    生成随机模块，支持类型复用。
    num_types: 模块类型的数量。例如 num_modules=10, num_types=3，则平均每种类型有 3-4 个模块。
    """
    modules = []
    # 预定义类型列表
    types = [f"Type_{chr(65+i)}" for i in range(num_types)] # Type_A, Type_B, ...

    for i in range(num_modules):
        module_id = f"M{i}"
        
        # 随机分配一个类型
        m_type = random.choice(types)
        
        # 随机端口数量 (同类型的模块通常应该有相同的端口结构，为了简化，这里我们假设同类型端口结构可能略有不同，
        # 但在真实场景中，同 type 应该有完全一致的 input_list/output_list。
        # 为了保证映射逻辑不报错，建议此处让结构稍微“巧合”一点，或者在映射时容错。
        # 最稳妥的方式：根据类型固定端口数量)
        
        # === 简单策略：基于 type 的哈希值决定端口数，保证同 type 结构一致 ===
        seed = sum(ord(c) for c in m_type)
        random.seed(seed) 
        n_in = random.randint(1, max_ports)
        n_out = random.randint(1, max_ports)
        # 恢复随机种子
        random.seed() 
        
        # 生成端口
        inputs = [f"in_{k}" for k in range(n_in)]
        outputs = [f"out_{k}" for k in range(n_out)]
        
        time = random.randint(*time_range)
        
        # 创建模块 (传入 type)
        m = Module(module_id, inputs, outputs, time, module_type=m_type)
        modules.append(m)
        
    return modules

def generate_dag_task(task_id, num_active_modules, num_spare_modules=0, num_types=3, avg_degree=1.5, conflict_prob=0.3):
    """
    生成包含冲突和备用资源的 DAG 任务。
    
    参数:
        num_active_modules: 初始参与连接的模块数量 (骨干网络)
        num_spare_modules:  空闲模块数量 (不参与初始连接，放入 spare pool)
        num_types:         模块类型总数 (用于制造同类型模块)
        conflict_prob:     端口冲突概率
    """
    # 1. 生成所有模块 (Active + Spare)
    total_modules = num_active_modules + num_spare_modules
    all_modules = generate_random_modules(total_modules, num_types=num_types)
    
    # 分离 Active 和 Spare
    # 前 num_active_modules 个作为骨干，后面的是备用
    active_mods = all_modules[:num_active_modules]
    spare_mods = all_modules[num_active_modules:]
    
    task = Task(task_id, data_size=random.randint(50, 150))
    
    # 将所有模块都加入 Task (包括空闲的)
    for m in all_modules:
        task.add_module(m)

    # 2. 仅对 Active 模块构建 DAG 拓扑
    # (这部分逻辑与之前类似，但只操作 active_mods)
    
    random.shuffle(active_mods)
    
    # 确定输入/输出层
    n_in = max(1, int(num_active_modules * 0.2))
    n_out = max(1, int(num_active_modules * 0.2))
    
    input_mods = active_mods[:n_in]
    output_mods = active_mods[-n_out:]
    middle_mods = [m for m in active_mods if m not in input_mods and m not in output_mods]

    task.input_modules = input_mods
    task.output_modules = output_mods

    # 分配层级
    module_ranks = {}
    max_rank = 4
    if middle_mods:
        max_rank = max(3, len(middle_mods) // 2 + 2)
    
    for m in input_mods: module_ranks[m] = 0
    for m in output_mods: module_ranks[m] = max_rank
    for m in middle_mods: module_ranks[m] = random.randint(1, max_rank - 1)

    connections = []

    def try_add_connection(src, dst):
        if module_ranks[src] >= module_ranks[dst]: return False
        
        src_port = random.choice(src.output_list)
        
        existing_dst_ports = [c['dst_port'] for c in connections if c['dst'] == dst]
        available_ports = [p for p in dst.input_list if p not in existing_dst_ports]
        
        target_port = None
        # 根据概率制造冲突
        if random.random() < conflict_prob and existing_dst_ports:
            target_port = random.choice(existing_dst_ports)
        else:
            if available_ports:
                target_port = random.choice(available_ports)
            else:
                target_port = random.choice(dst.input_list)
        
        connections.append({
            "src": src, "src_port": src_port,
            "dst": dst, "dst_port": target_port
        })
        return True

    # 构建骨干
    potential_targets = middle_mods + output_mods
    potential_targets.sort(key=lambda m: module_ranks[m])
    for dst in potential_targets:
        candidates = [m for m in (input_mods + middle_mods) if module_ranks[m] < module_ranks[dst]]
        if candidates: try_add_connection(random.choice(candidates), dst)

    potential_sources = input_mods + middle_mods
    for src in potential_sources:
        has_outgoing = any(c['src'] == src for c in connections)
        if not has_outgoing:
            candidates = [m for m in (middle_mods + output_mods) if module_ranks[m] > module_ranks[src]]
            if candidates: try_add_connection(src, random.choice(candidates))

    # 随机连接
    target_edges = int(num_active_modules * avg_degree)
    curr_edges = len(connections)
    attempts = 0
    while curr_edges < target_edges and attempts < num_active_modules * 5:
        src = random.choice(input_mods + middle_mods)
        dst = random.choice(middle_mods + output_mods)
        if src == dst: continue
        exists = any(c['src'] == src and c['dst'] == dst for c in connections)
        if exists: 
            attempts += 1
            continue
        if try_add_connection(src, dst): curr_edges += 1
        else: attempts += 1

    # 写入 Task
    for c in connections:
        task.add_connection(c['src'], c['src_port'], c['dst'], c['dst_port'])
    
    print(f"随机任务生成完毕: 总模块 {total_modules} (骨干 {num_active_modules} + 备用 {num_spare_modules}), 类型数 {num_types}")
    return task

def load_task_from_json(json_path):
    with open(json_path, "r", encoding="utf-8") as f:
        config = json.load(f)

    task = Task(config["task_id"], config.get("data_size", 100))
    modules = {}

    # 1️⃣ 创建模块并加入 task
    for m in config["modules"]:
        module = Module(
            module_id=m["module_id"],
            input_list=m.get("inputs", []),
            output_list=m.get("outputs", []),
            time=m.get("time", 1),
            module_type=m.get("type", None)  # 🔥 读取 type 字段
        )
        modules[m["module_id"]] = module
        task.add_module(module)

    # 2️⃣ 添加连接
    for conn in config["connections"]:
        task.add_connection(
            modules[conn["src"]],
            conn["src_port"],
            modules[conn["dst"]],
            conn["dst_port"]
        )

    # 3️⃣ 设置输入模块 & 输出模块
    task.input_modules = [modules[m] for m in config.get("input_modules", [])]
    task.output_modules = [modules[m] for m in config.get("output_modules", [])]

    # 返回模块对象，方便可视化
    input_node = task.input_modules[0] if task.input_modules else None
    output_node = task.output_modules[0] if task.output_modules else None

    return task, input_node, output_node

def visualize_task_graph(task, best_chrom, input_node=None, output_node=None):
    """
    可视化任务分区（使用完整模块图统一布局 + 最终调度结果 task.result）
    原始任务图仅展示模块连接；
    批次子图展示包含缓存（buf）后的连接情况。
    """

    # ==================== 设置中文字体 ====================
    import matplotlib.pyplot as plt
    import networkx as nx
    import numpy as np # 确保导入numpy
    
    # 尝试设置字体，防止中文乱码
    plt.rcParams['font.sans-serif'] = ['SimHei', 'Microsoft YaHei', 'DejaVu Sans']
    plt.rcParams['axes.unicode_minus'] = False

    # ==================== 1. 准备颜色映射数据 ====================
    # 提取所有输入和输出模块的 ID 集合
    input_ids = set(m.module_id for m in task.input_modules)
    output_ids = set(m.module_id for m in task.output_modules)

    batch_groups = task.result
    num_batches = len(batch_groups)

    # ==================== 2. 统一布局（只使用模块节点，不含buf） ====================
    G_complete = nx.DiGraph()
    for m in task.modules:
        G_complete.add_node(m.module_id)
    for conn in task.connections:
        # 兼容处理：确保获取 ID 字符串
        src_id = conn["src"].module_id if hasattr(conn["src"], "module_id") else conn["src"]
        dst_id = conn["dst"].module_id if hasattr(conn["dst"], "module_id") else conn["dst"]
        G_complete.add_edge(src_id, dst_id)

    # 固定布局种子，保证每次画图位置一致
    unified_pos = nx.spring_layout(G_complete, seed=42)  

    # ==================== 3. 绘图区域初始化 ====================
    # 动态调整画布大小
    fig = plt.figure(figsize=(5 * (num_batches + 1), 6))
    
    # 创建子图：左边是原始图，右边依次是各批次图
    ax_original = plt.subplot2grid((1, num_batches + 1), (0, 0))
    batch_axes = [
        plt.subplot2grid((1, num_batches + 1), (0, i + 1))
        for i in range(num_batches)
    ]

    # ==================== 4. 绘制原始任务图（无 buf） ====================
    node_colors = []
    for n in G_complete.nodes():
        if n in input_ids:
            node_colors.append("lightgreen")  # 输入模块：绿色
        elif n in output_ids:
            node_colors.append("lightcoral")  # 输出模块：红色
        else:
            node_colors.append("lightblue")   # 普通模块：蓝色

    nx.draw(G_complete, unified_pos, ax=ax_original, with_labels=True,
            node_size=800, node_color=node_colors, arrows=True, font_size=9)

    # 绘制边标签（端口信息）
    edge_labels = {}
    for conn in task.connections:
        src_id = conn["src"].module_id if hasattr(conn["src"], "module_id") else conn["src"]
        dst_id = conn["dst"].module_id if hasattr(conn["dst"], "module_id") else conn["dst"]
        edge_labels[(src_id, dst_id)] = f'{conn["src_port"]}->{conn["dst_port"]}'
        
    nx.draw_networkx_edge_labels(G_complete, unified_pos, edge_labels=edge_labels,
                                 ax=ax_original, font_size=7)

    ax_original.set_title(f'原始任务图\n(模块: {len(task.modules)}, 连接: {len(task.connections)})',
                          fontsize=12, pad=10)
    ax_original.axis('on')
    ax_original.grid(True, alpha=0.3)

    # ==================== 5. 绘制批次图（含 buf） ====================
    sorted_batches = sorted(batch_groups.items())
    
    for i, (batch, conns) in enumerate(sorted_batches):
        ax = batch_axes[i]
        G_batch = nx.DiGraph()

        # 添加节点 & 边
        for conn in conns:
            src = conn["src"]
            dst = conn["dst"]
            src_id = src.module_id if hasattr(src, "module_id") else src
            dst_id = dst.module_id if hasattr(dst, "module_id") else dst
            G_batch.add_node(src_id)
            G_batch.add_node(dst_id)
            G_batch.add_edge(src_id, dst_id)

        # --- 修复 buf 坐标问题 ---
        batch_pos = unified_pos.copy()
        
        for node in G_batch.nodes():
            # 如果是 Buffer 节点（名字以 buf 开头）
            if isinstance(node, str) and node.lower().startswith("buf"):
                # 尝试放在其邻居附近
                neighbors = list(G_batch.predecessors(node)) + list(G_batch.successors(node))
                ref_node = None
                for n in neighbors:
                    if n in unified_pos:
                        ref_node = n
                        break
                
                if ref_node:
                    # 稍微偏移一点
                    batch_pos[node] = unified_pos[ref_node] + np.array([0.1, -0.1])
                else:
                    batch_pos[node] = np.random.rand(2) # 实在找不到就随机

        # --- 设置节点颜色（关键修改） ---
        batch_node_colors = []
        for n in G_batch.nodes():
            # 1. Buffer 节点 -> 橙色
            if isinstance(n, str) and n.lower().startswith("buf"):
                batch_node_colors.append("orange")
            # 2. 输入模块 -> 绿色
            elif n in input_ids:
                batch_node_colors.append("lightgreen")
            # 3. 输出模块 -> 红色
            elif n in output_ids:
                batch_node_colors.append("lightcoral")
            # 4. 其他模块 -> 蓝色
            else:
                batch_node_colors.append("lightblue")

        # 绘制批次子图
        nx.draw(G_batch, batch_pos, ax=ax, with_labels=True, node_size=800,
                node_color=batch_node_colors, arrows=True, font_size=9,
                edge_color="black", width=1.5) # 边颜色改回黑色更清晰

        # 画端口标签
        batch_edge_labels = {
            (conn["src"].module_id if hasattr(conn["src"], "module_id") else conn["src"],
             conn["dst"].module_id if hasattr(conn["dst"], "module_id") else conn["dst"]):
                f'{conn.get("src_port", "")}→{conn.get("dst_port", "")}'
            for conn in conns
        }
        nx.draw_networkx_edge_labels(G_batch, batch_pos, edge_labels=batch_edge_labels,
                                    ax=ax, font_size=7)

        ax.set_title(f'批次 {batch}', fontsize=12, pad=10)
        ax.axis('on')
        ax.grid(True, alpha=0.3)

    plt.suptitle(f'任务分区', fontsize=14, y=0.98)
    plt.tight_layout()
    plt.subplots_adjust(top=0.9)
    plt.show()

def export_ga_result_to_drl_csv(tasks_with_results, filename="drl_tasks.csv"):
    """
    将 GA 计算出的批次结果导出为 DRL 训练所需的 task.csv 格式。
    """
    csv_data = []
    
    for task_obj in tasks_with_results:
        # 获取排序后的批次 ID
        sorted_batches = sorted(task_obj.result.keys())
        
        stage_list = []
        for stage_idx, batch_id in enumerate(sorted_batches):
            conns = task_obj.result[batch_id]
            
            # 1. 找出该批次涉及的所有“唯一”模块实例
            # (例如 Worker1 和 Worker2 是两个不同实例，但类型都是 Worker)
            unique_modules_in_batch = set()
            for conn in conns:
                # 记录源模块
                src = conn['src']
                if hasattr(src, 'module_id'): # 是 Module 对象
                    unique_modules_in_batch.add(src)
                elif isinstance(src, str): # 是 Buffer 字符串
                    unique_modules_in_batch.add(src)
                
                # 记录目标模块
                dst = conn['dst']
                if hasattr(dst, 'module_id'):
                    unique_modules_in_batch.add(dst)
                elif isinstance(dst, str):
                    unique_modules_in_batch.add(dst)

            # 2. 统计每种“类型”的数量
            resource_counts = {}
            for m in unique_modules_in_batch:
                # 获取类型名称
                m_type = "Unknown"
                if hasattr(m, 'type') and m.type:
                    m_type = m.type
                elif hasattr(m, 'module_id'): # 如果没设置 type，回退到 ID 或默认
                    m_type = m.module_id 
                elif isinstance(m, str) and "buf" in m.lower():
                    m_type = "Buffer" # 统一 Buffer 类型
                
                # 累加数量
                resource_counts[m_type] = resource_counts.get(m_type, 0) + 1
            
            # 3. 添加到阶段列表 (modules 字段现在是一个字典)
            stage_list.append({
                "stage": stage_idx + 1,
                "modules": resource_counts # 例如 {"Worker": 2, "Buffer": 1}
            })
            
        # 添加任务记录
        csv_data.append({
            "task_id": task_obj.task_id,
            "data_len": task_obj.data_size,
            "priority": getattr(task_obj, 'priority', 5), # 假设 Task 有 priority 属性，否则默认 5
            "stages": json.dumps(stage_list) # 序列化 JSON
        })
        
    # 导出 CSV
    df = pd.DataFrame(csv_data)
    df.to_csv(filename, index=False)
    print(f"✅ [优化版] DRL 任务文件已导出: {filename} (包含精确资源计数)")