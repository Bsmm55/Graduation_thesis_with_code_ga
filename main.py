from utils import generate_dag_task, visualize_task_graph, load_task_from_json, export_ga_result_to_drl_csv
from ga_partition import genetic_algorithm

if __name__ == "__main__":
    # ==========================================
    # 1. 生成测试任务 (包含备用资源池)
    # ==========================================
    # （1）随机生成
    task = generate_dag_task(
        task_id="Task_Auto_Offload", 
        num_active_modules=5, 
        num_spare_modules=3, 
        num_types=3, 
        avg_degree=1.5,
        conflict_prob=0.5  # 高冲突概率
    )
    
    # （2）JSON 加载
    # task, _, _ = load_task_from_json("task1.json")

    # ==========================================
    # 2. 预处理：分析分流选项
    # ==========================================
    # 这一步会分析 task.connections，找出哪些连接的目标端口存在冲突，
    # 并查找 spare pool 中是否有同类型的模块可用。
    print("\n>>> 分析可用的分流选项 (Spare Resources)...")
    offload_options = task.analyze_offload_options()
    
    # 打印一些分析信息
    conflict_count = 0
    option_count = 0
    for i, opts in enumerate(offload_options):
        if opts:
            conflict_count += 1
            option_count += len(opts)
            # print(f"  连接 #{i} ({task.connections[i]['src'].module_id}->{task.connections[i]['dst'].module_id}) 可分流至: {[m.module_id for m in opts]}")
    print(f"  发现 {conflict_count} 处潜在冲突，累计提供 {option_count} 个备用资源选项。")

    # ==========================================
    # 3. 运行多目标 GA 调度
    # ==========================================
    # 权重配置是调节策略的关键：
    # - weights['time']: 1.0
    # - weights['resource']: 20.0 
    #   -> 这意味着启用一个备用模块的“代价”相当于增加 20 个单位的时间。
    #   -> 如果启用备用模块能减少的总时间 > 20，GA 就会倾向于启用它；否则 GA 会倾向于分批次。
    print("\n>>> 开始 GA 调度 (多目标：时间 vs 资源)...")
    best_chrom, best_fitness = genetic_algorithm(
        task, 
        offload_options, 
        pop_size=50, 
        generations=500, 
        weights={'time': 1.0, 'resource': 20.0}, # 调整这里来改变偏好
        max_round=15
    )

    # ==========================================
    # 4. 后处理：应用资源选择结果
    # ==========================================
    # best_chrom 包含两部分：[批次基因... | 资源基因...]
    num_conns = len(task.connections)
    best_batch_chrom = best_chrom[:num_conns]
    best_res_genes = best_chrom[num_conns:]
    
    print(f"\n>>> 最优适应度: {best_fitness:.2f}")
    
    # 将 GA 的决策应用到 Task 的连接上
    final_connections = []
    used_spares = set()
    
    for idx, conn in enumerate(task.connections):
        new_conn = conn.copy()
        
        # 检查该连接是否选择了备用资源
        choice = best_res_genes[idx]
        if choice > 0:
            # 获取对应的备用模块
            options = offload_options[idx]
            if choice <= len(options):
                spare = options[choice - 1]
                
                # --- 端口映射 (Port Mapping) ---
                # 必须找到备用模块上对应的端口名，否则连线会错
                try:
                    # 1. 找到原连接在原目标模块 input_list 中的索引
                    orig_dst = conn['dst']
                    port_idx = orig_dst.input_list.index(conn['dst_port'])
                    
                    # 2. 映射到备用模块的对应端口
                    mapped_port = spare.input_list[port_idx]
                    
                    # 3. 修改连接目标
                    new_conn['dst'] = spare
                    new_conn['dst_port'] = mapped_port
                    used_spares.add(spare.module_id)
                except (ValueError, IndexError):
                    print(f"  [Warn] 端口映射失败，连接 #{idx} 保持原状。")
        
        final_connections.append(new_conn)
    
    # 更新任务连接
    task.connections = final_connections
    
    print(f"  最终决策: 启用了 {len(used_spares)} 个备用模块 -> {list(used_spares)}")
    
    # ==========================================
    # 5. 生成结果与可视化
    # ==========================================
    task.generate_result(best_batch_chrom)
    
    print("\n>>> 批次调度明细:")
    task.print_batch_allocation()
    
    print("\n>>> 正在绘图...")
    visualize_task_graph(task, best_batch_chrom)

    # ==========================================
    # 6. 导出结果为 DRL 训练格式 CSV
    # ==========================================
    print("\n>>> 导出结果为 DRL 训练格式 CSV...")
    export_ga_result_to_drl_csv([task], "drl_tasks.csv")
    print("  导出完成，文件名：drl_tasks.csv")