import pyodbc
import pandas as pd
import datetime
import logging
import logging.config
import os
import warnings
import ae_msd
import time
warnings.filterwarnings('ignore')

ae_msd.setImpalaOdbcValues()

#path = "/home/dte1nh3/KPI_scripts/"
path = os.getcwd() + '/'
logger=ae_msd.loggingConfigSupplier()
logger.info("started getting cluster database names")


plant_connection_list={"AnP":"ANP","BrgP":"BRGP","CljP":"CLJP","HtvP":"HTVP","JuP1":"JUP1","MdP":"MDP","MoP":"MOP","Nh3P":"NH3P","PgP1":"PGP1","RtP2":"RTP2","SzP":"SZP","SzhP1":"SZHP1"}

#data is collected in this list:
system_plant_db_data = []


for plant,dsn_name  in plant_connection_list.items():

    connection = pyodbc.connect("DSN=%s" % dsn_name, autocommit=True)
    all_dbs = pd.read_sql("""SHOW DATABASES""", connection)["name"].tolist()

    webscada_db_list = ["proc_pressfit", "proc_vcu_plc_pgp1", "proc_ecur_plc", "test_pe", "proc_pe", "proc_finalassembly","proc_vcu_plc_wujp"]

    for db in all_dbs:
        if("user_" not in db and "test" not in db and "share_" not in db):
            try:  # mes databases start with proc_ and contain a locations table, proc_mes_processes only contains views
                if("proc_" in db and db != "proc_mes_processes"):
                    location_tables = pd.read_sql("SHOW TABLES IN "+db+" LIKE 'locations'", connection)
                    result_tables = pd.read_sql("SHOW TABLES IN "+db+" LIKE 'results'", connection)
                    setupuniqueparts_tables = pd.read_sql("SHOW TABLES IN "+db+" LIKE 'setupuniqueparts'", connection)

                    if((len(location_tables)>0) and (len(result_tables)>0) and (len(setupuniqueparts_tables)>0)):
                        system_plant_db_data.append(["MES", plant, db])

                #mws_tables = pd.read_sql("SHOW TABLES IN "+db+" LIKE 'mws_ogg123'", connection)
                #if(len(mws_tables)>0):
                #    system_plant_db_data.append(["MWS", plant, db])

                if(db == "proc_mes_pdamda"):
                    show_tables = pd.read_sql("show tables in proc_mes_pdamda", connection)
                    if(len(show_tables)>0):
                        system_plant_db_data.append(["MES-PDAMDA",plant,db])

                if(db == "proc_radar"):
                    system_plant_db_data.append(["Radar", plant, db])

                if(db == "proc_smt"):
                    system_plant_db_data.append(["SMT", plant, db])

                if(db == "proc_rtctm"):
                    system_plant_db_data.append(["RTCTM", plant, db])

                if(db == "proc_matdb"):
                    system_plant_db_data.append(["MAT", plant, db])

                if(db == "proc_mws"):
                    system_plant_db_data.append(["MWS-xml", plant, db])
                       
                if(db == "proc_cmmes"):
                    system_plant_db_data.append(["MES-CM", plant, db])
                
                if(db == "proc_masterdata"):
                    system_plant_db_data.append(["MMPD", plant, db])
               
                if(db == "proc_processdetails"):
                    table_list = ["scr_atlas_copco_tightening","scr_tightening_rexroth_controller"]
                    show_tables = pd.read_sql("show tables in proc_processdetails", connection)["name"].tolist()
                    if(len(show_tables)>0):
                        for table in show_tables:
                            if table in table_list:
                               system_plant_db_data.append([table, plant, db])

            except:
                logger.warning("problem with database: "+db)
                print("problem with database: "+db)

        if ("user_" not in db and "share_" not in db):
            try:
                if (db in webscada_db_list):
                    print("db:", db)
                    webscada_table_list = ["hybrid_optical_bonding", "station_error_matrix", "vcu_dispensing",
                                           "vcu_tightening_plc", "sep_asenticsaoi_dbc", "sep_asenticsaoi_heatsink",
                                           "ilb_laserbonder_aoi", "spi_sinterpasteinspection_base", "pbd_pick_place_chip",
                                           "bww_kns_bonder", "pindata"]
                    webscada_tables = None
                    for table in webscada_table_list:
                        webscada_tables = pd.read_sql("SHOW TABLES IN " + db + " LIKE '" + table + "'", connection)
                        print("webscada_tables:", webscada_tables)

                        if len(webscada_tables) > 0:
                            print("Table exists:", table)
                            system_plant_db_data.append(["Webscada", plant, db])
                        else:
                            print("Table does not exist:", table)
            except:
                logging.warning("problem with database: " + db)
                print("problem with database: " + db)
    logger.info(plant + " done")
    print(plant +"  done")
    time.sleep(10)


system_plant_db_df = pd.DataFrame(system_plant_db_data, columns=["system", "plant", "database"])

try:
    os.remove(path+"data/last_weeks_data/system_plant_dbs.csv")
except FileNotFoundError:
    logger.error("File not found in the corresponding path : "+path+"data/last_weeks_data/system_plant_dbs.csv")
    logger.exception("Exception while removing the file from path : "+path+"data/last_weeks_data/system_plant_dbs.csv")
    print("Exception while removing the file from path : "+path+"data/last_weeks_data/system_plant_dbs.csv")

try:
    os.rename(path+"data/system_plant_dbs.csv", path+"data/last_weeks_data/system_plant_dbs.csv")
except FileNotFoundError:
    logger.error("File not found in the corresponding path : "+path+"data/last_weeks_data/system_plant_dbs.csv")
    logger.exception("Exception while renaming the file from path : "+path+"data/last_weeks_data/system_plant_dbs.csv")
    print("Exception while renaming the file from path : "+path+"data/last_weeks_data/system_plant_dbs.csv")


system_plant_db_df.to_csv(path+"data/system_plant_dbs.csv", index=False)

logger.info("done getting cluster database names")
print("done getting cluster database names")

