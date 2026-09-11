################################################################################
# MAPS Data analysis program - DUAL SEASON FULL SCRIPT
# Runs Breeding (May-Aug) and Non-Breeding (Nov 1 - Feb 15) Seasons for All Species
################################################################################

################################################################################
# SECTION 1. Load packages 
################################################################################
library(data.table)
library(foreign) 
library(lubridate) 
library(msm) 
library(padr) 
library(rlang) 
library(reshape2) 
library(RMark) 
library(stringr) 
library(tidyverse) 
library(writexl) 
library(collapsibleTree)
library(cowplot) 
library(datasets)
library(dplyr)
library(DT)
library(ggplot2)
library(ggpubr)
library(grid)
library(gridExtra)
library(leaflet)
library(leaflet.extras)
library(lme4) 
library(magrittr) 
library(png) 
library(qdapTools) 
library(rvest)
library(tigris)
library(tools)
library(vroom)  
library(vctrs)
library(zip)

################################################################################
# SECTION 2. Read in and clean up data
################################################################################
Sys.setenv(PATH = paste("C:/Program Files/MARK", Sys.getenv("PATH"), sep=";"))
options(RMark.mark.path = "C:/Program Files/MARK/mark32.exe")
system('"C:/Program Files/MARK/mark32.exe"', intern = TRUE)

setwd("C:/Users/kmmci/Downloads")
spcodefile <- read.dbf("C:/Users/kmmci/Downloads/SPCODE25.DBF")  
cntrlfile <- read.dbf("C:/Users/kmmci/Downloads/CNTRL.DBF")  
cntrlfile[, ] <- lapply(cntrlfile[, ], as.character)
cntrlfile <- subset(cntrlfile, select = c(LOC,STATION,STA2,16:(ncol(cntrlfile)-3))) 
cntrlfile[is.na(cntrlfile)]<-'B'
cntrlwork <<- cntrlfile
vcntrlfile <- reshape2::melt(cntrlwork, id=c("LOC","STATION","STA2"))  
names(vcntrlfile) <- c("LOC","STATION","STA2","Year","CNTRLYR")
vcntrlfile$Year <- gsub('D', '19', vcntrlfile$Year)
vcntrlfile$Year <- as.numeric(vcntrlfile$Year)
vcntrlfile$Year <- ifelse(vcntrlfile$Year <= 1988,  vcntrlfile$Year+100, vcntrlfile$Year)

statlist <- c("BSGR")
appendix_statlist <- c("BSGR")
lastyear <- 2025
firstyear <- 2016 
graph_sta <- "N"

# Loading original files
bandingdat_raw <- read.csv("BandingData.csv")
effortdat <- read.csv("EffortData.csv")
statusdat <- read.csv("BreedingStatusData.csv")
appendix_dat <- statusdat 
tmpspcodefile <- spcodefile  

###### Base Cleaning for Banding Data
bandingdat_raw$Year <- year(ymd(bandingdat_raw$DATE)) 
bandingdat_raw$Month <- month(ymd(bandingdat_raw$DATE)) 
bandingdat_raw$Day <- day(ymd(bandingdat_raw$DATE))

bandingdat_raw <- bandingdat_raw %>% 
  filter(STATION %in% statlist) %>%
  subset(!(C %in% c("D", "L"))) %>% 
  as.data.frame()

###### Effort
effortdat <- effortdat %>% 
  filter(STATION %in% statlist)  
effortdat$Year <- year(ymd(effortdat$DATE)) 
effortdat$Month <- month(ymd(effortdat$DATE)) 
effortdat$Day <- day(ymd(effortdat$DATE))
effortdat <- effortdat %>% 
  filter(Year >= firstyear & Year <= lastyear)  %>% 
  mutate(across(START:END, \(x) str_pad(x, width = 3, pad = "0"))) %>% 
  as.data.frame()
effortdat$IP <- as.numeric(as.character(effortdat$IP))

#### Standardize NETHOURS naming and create Pooled data
nethrs_imported <- read.csv("MAPS_Calculated_NET-HOURS.csv") %>%
  rename(Year = YEAR, NETHOURS = YR_NETHRS) %>%
  distinct(STATION, Year, .keep_all = TRUE)

nethrs_stns <- nethrs_imported %>% as.data.frame()
nethrs_loc <- nethrs_stns %>%
  group_by(Year) %>%
  summarize(NETHOURS = sum(NETHOURS, na.rm = TRUE)) %>%
  mutate(STATION = "Pooled", LOC = "Pooled") %>%
  as.data.frame()

nethrs_loc_SPA <- nethrs_loc
nethrs_stns_SPA <- nethrs_stns

###### Breeding Status 
statusdat <- statusdat %>% 
  filter(STATION %in% statlist)  
statusdat <- statusdat %>% 
  mutate(Year = as.numeric(YR)) %>% 
  filter(Year >= firstyear & Year <= lastyear)  %>% 
  as.data.frame()

#### create SN file
tmpsplist <- unique(c(statusdat$SPEC, bandingdat_raw$SPEC))

sp_all_hold <<- subset(tmpspcodefile, tmpspcodefile$SPN == 999999)  
spcodefile <- tmpspcodefile %>% 
  filter(SPEC %in% tmpsplist) %>%  
  arrange(NUMB, ENO) %>%  
  group_by(NUMB) %>%        
  slice(1) %>%              
  rbind(sp_all_hold)
spcodefile2 <- subset(spcodefile, select = c(SPN,NUMB,SPEC,COMMONNAME))  

spcodefile2$NUMB <- as.factor(as.integer(as.character(spcodefile2$NUMB))) 

statusdat <- statusdat %>% 
  distinct(LOC, STATION, NUMB, SPEC, YR, .keep_all = T) 
statusdat$YS <- as.character(statusdat$YS)
data_wide <- reshape2::dcast(statusdat, LOC + STATION + NUMB + SPEC ~ YR, value.var="YS", fill='.') 
data_wide[is.na(data_wide)] <- '.'
data_wide$avar <- rowSums(data_wide == "W" | data_wide == "D" | data_wide == "-" )
data_wide$mvar <- rowSums(data_wide == "M" | data_wide == "E" )
data_wide$qvar <- rowSums(data_wide == "?")
data_wide$tvar <- rowSums(data_wide == "T")
data_wide$lvar <- rowSums(data_wide == "A" | data_wide == "H" )
data_wide$bvar <- rowSums(data_wide == "B" | data_wide == "P" | data_wide == "L" )
data_wide$BRSTAT <- "x"
data_wide$BRSTAT[data_wide$qvar>0] <- "?"
data_wide$BRSTAT[data_wide$mvar>0 & data_wide$BRSTAT=='x'] <- "M"
data_wide$BRSTAT[data_wide$lvar>0 & data_wide$BRSTAT=='x'] <- "A"
data_wide$BRSTAT[data_wide$tvar>0 & data_wide$bvar==0 & data_wide$BRSTAT=='x'] <- "T"
data_wide$BRSTAT[data_wide$bvar>0 & data_wide$tvar==0 & data_wide$avar==0 & data_wide$BRSTAT=='x'] <- "B"
data_wide$BRSTAT[data_wide$bvar > (data_wide$avar+ data_wide$tvar + data_wide$qvar) & data_wide$BRSTAT=='x'] <- "U"
data_wide$BRSTAT[data_wide$bvar <= (data_wide$avar+ data_wide$tvar + data_wide$qvar) & data_wide$BRSTAT=='x'] <- "O"
data_wide$BRSTAT[(data_wide$bvar + data_wide$avar + data_wide$tvar + data_wide$qvar + data_wide$mvar + data_wide$lvar)==0 & data_wide$BRSTAT=='x'] <- "-"
data_wide = subset(data_wide, select = -c(avar,mvar,qvar,tvar,lvar,bvar))
SN_temp <<-data_wide
rm(data_wide)

vcntrlfile <- vcntrlfile %>% 
  filter(STATION %in% statlist)  

################################################################################
# SECTION 3. DUAL SEASON PROCESSING & GRAPHING LOOP (Breeding & Non-Breeding)
################################################################################
seasons <- c("Breeding", "NonBreeding")

for (curr_season in seasons) {
  message("\n==================================================")
  message(">>> PROCESSING SEASON: ", curr_season)
  message("==================================================")
  
  bandingdat <- bandingdat_raw
  
  if (curr_season == "Breeding") {
    bandingdat <- subset(bandingdat, Month < 9 & Month > 4)
    bandingdat$Analysis_Year <- bandingdat$Year
  } else {
    # Non-Breeding: November 1st to February 15th
    # Winter spans across calendar years (Nov-Dec of Year T, Jan-Feb of Year T+1)
    bandingdat <- subset(bandingdat, 
                         (Month == 11 & Day >= 1) | 
                           (Month == 12) | 
                           (Month == 1) | 
                           (Month == 2 & Day <= 15))
    bandingdat$Analysis_Year <- ifelse(bandingdat$Month >= 11, bandingdat$Year + 1, bandingdat$Year)
  }
  
  bandingdat <- subset(bandingdat, Analysis_Year >= firstyear & Analysis_Year <= lastyear)
  bandingdat$Year <- bandingdat$Analysis_Year
  
  if (curr_season == "Breeding") {
    bandshrt_wrk <- subset(bandingdat, C %in% c("N","R","U") & 
                             N %in% c(" ","-","+","H","G","U","R"))
  } else {
    bandshrt_wrk <- subset(bandingdat, C %in% c("N","R","U","C"))
  }
  
  bandshrt_wrk$NUMB <- as.factor(as.integer(as.character(bandshrt_wrk$NUMB)))
  
  tmp <- subset(SN_temp, select = c(LOC, STATION, NUMB, SPEC, BRSTAT))
  bandshrt_wrk <- merge(bandshrt_wrk, tmp, by=c("LOC","STATION","NUMB","SPEC"), all.x=TRUE)
  bandshrt_wrk <- merge(bandshrt_wrk, vcntrlfile, by=c("LOC","STATION","Year"), all.x=TRUE) 
  tmp <- unique(subset(effortdat, select = c(LOC, STATION, DATE, IP, SP, NET, ANET))) 
  bandshrt_wrk <- merge(bandshrt_wrk, tmp, by=c("LOC","STATION","DATE", "NET", "ANET"), all.x=TRUE) 
  tmp <- unique(subset(tmp, select = c(LOC, STATION, DATE, IP, SP)))  
  bandshrt_wrk <- merge(bandshrt_wrk, tmp, by=c("LOC","STATION","DATE"), all.x=TRUE) 
  bandshrt_wrk <- bandshrt_wrk %>% mutate(IP.x = coalesce(IP.x,IP.y))  
  bandshrt_wrk <- bandshrt_wrk %>% mutate(SP.x = coalesce(SP.x,SP.y))  
  bandshrt_wrk <- subset(bandshrt_wrk, select = -c(IP.y, SP.y))  
  bandshrt_wrk <- bandshrt_wrk  %>% dplyr::rename(IP = IP.x, SP = SP.x) 
  
  if (curr_season == "Breeding") {
    bandshrt_wrk <- subset(bandshrt_wrk, bandshrt_wrk$N!="S" & bandshrt_wrk$N!="O" & bandshrt_wrk$N!="D" & bandshrt_wrk$N!="T" & bandshrt_wrk$N!="E")
    bandshrt_wrk <- subset(bandshrt_wrk, as.numeric(as.character(bandshrt_wrk$IP)) >= 1 & as.numeric(as.character(bandshrt_wrk$IP)) <= 10)
  }
  
  bandshrt_wrk <- droplevels(bandshrt_wrk)
  bandshrt_wrk <- bandshrt_wrk  %>% left_join(spcodefile2, by = c("NUMB"))
  bandshrt_wrk$SPEC.x <- as.character(bandshrt_wrk$SPEC.x)
  bandshrt_wrk$SPEC.y <- as.character(bandshrt_wrk$SPEC.y)
  bandshrt_wrk$SPEC.x <- ifelse(bandshrt_wrk$SPEC.x == bandshrt_wrk$SPEC.y,  bandshrt_wrk$SPEC.x, bandshrt_wrk$SPEC.y)
  bandshrt_wrk <- bandshrt_wrk  %>%
    select(-SPEC.y) %>%
    select(-SPN.y) %>%
    rename_with(~ sub("\\.x", "", .), contains(".x"))        
  
  if (curr_season == "Breeding") {
    bandtmp <- subset(bandshrt_wrk, (bandshrt_wrk$Year >= firstyear) & (bandshrt_wrk$Year <= lastyear) &
                        bandshrt_wrk$BRSTAT != "M" & bandshrt_wrk$BRSTAT != "A" &
                        bandshrt_wrk$SP == "A" & !is.na(bandshrt_wrk$BAND))
  } else {
    bandtmp <- subset(bandshrt_wrk, (bandshrt_wrk$Year >= firstyear) & (bandshrt_wrk$Year <= lastyear) &
                        !is.na(bandshrt_wrk$BAND))
  }
  
  workfile <- bandtmp %>% distinct(BAND, Year, .keep_all = TRUE)  
  workfile$AGE <- as.numeric(as.character(workfile$AGE))
  
  if (curr_season == "Breeding") {
    workfileB <- subset(workfile, workfile$CNTRLYR == "B") 
  } else {
    workfileB <- workfile 
  }
  
  if (curr_season == "Breeding") {
    tmpADB <- subset(workfileB, workfileB$AGE == 1 | workfileB$AGE > 4) 
    tmpYGB <- subset(workfileB, workfileB$AGE == 2 | workfileB$AGE == 4)
  } else {
    tmpADB <- workfileB
    tmpYGB <- subset(workfileB, FALSE) 
  }
  
  tmpADB <- tmpADB %>% distinct(BAND, Year, STATION, NUMB, .keep_all = TRUE)
  rownames(tmpADB) <- NULL 
  
  if(nrow(tmpADB) > 0) {
    tmpADBT <- aggregate(tmpADB, by = list(tmpADB$NUMB, tmpADB$Year), FUN = length) 
    tmpADBT <- tmpADBT[, c(1:3)] 
    tmpADBT$STATION <- "Pooled" 
    tmpADBT <- tmpADBT[, c(4, 1:3)] 
    names(tmpADBT) <- c("STATION", "NUMB", "Year", "AdultsB")
    
    tmpX <- aggregate(tmpADB, by = list(tmpADB$Year), FUN = length) 
    tmpX <- tmpX[, 1:2] 
    tmpX$NUMB <- "99999" 
    tmpX$STATION <- "Pooled" 
    tmpX <- tmpX[, c(4, 3, 1:2)] 
    names(tmpX) <- c("STATION", "NUMB", "Year", "AdultsB")
    tmpADBT <- rbind(tmpADBT, tmpX)
  } else {
    tmpADBT <- data.frame(STATION=character(), NUMB=character(), Year=numeric(), AdultsB=numeric())
  }
  
  tmpYGB <- tmpYGB %>% distinct(BAND, Year, STATION, NUMB, .keep_all = TRUE)
  rownames(tmpYGB) <- NULL 
  
  if(nrow(tmpYGB) > 0) {
    tmpYGBT <- aggregate(tmpYGB, by = list(tmpYGB$NUMB, tmpYGB$Year), FUN = length) 
    tmpYGBT <- tmpYGBT[, c(1:3)] 
    tmpYGBT$STATION <- "Pooled" 
    tmpYGBT$STATION <- "Pooled" 
    tmpYGBT$STATION <- "Pooled" 
    tmpYGBT$STATION <- "Pooled" 
    tmpYGBT$STATION <- "Pooled" 
    tmpYGBT$STATION <- "Pooled" 
    tmpYGBT$STATION <- "Pooled" 
    tmpYGBT$STATION <- "Pooled" 
    tmpYGBT$STATION <- "Pooled" 
    tmpYGBT$STATION <- "Pooled" 
    tmpYGBT <- tmpYGBT[, c(4, 1:3)] 
    names(tmpYGBT) <- c("STATION", "NUMB", "Year", "YoungB")
    
    tmpX <- aggregate(tmpYGB, by = list(tmpYGB$Year), FUN = length) 
    tmpX <- tmpX[, 1:2] 
    tmpX$NUMB <- "99999" 
    tmpX$STATION <- "Pooled" 
    tmpX$STATION <- "Pooled" 
    tmpX$STATION <- "Pooled" 
    tmpX$STATION <- "Pooled" 
    tmpX$STATION <- "Pooled" 
    tmpX$STATION <- "Pooled" 
    tmpX$STATION <- "Pooled" 
    tmpX$STATION <- "Pooled" 
    tmpX$STATION <- "Pooled" 
    tmpX <- tmpX[, c(4, 3, 1:2)] 
    names(tmpX) <- c("STATION", "NUMB", "Year", "YoungB")
    tmpYGBT <- rbind(tmpYGBT, tmpX)
  } else {
    tmpYGBT <- data.frame(STATION=character(), NUMB=character(), Year=numeric(), YoungB=numeric())
  }
  
  PER600 <- merge(tmpADBT, tmpYGBT, all=TRUE)  
  
  all_stations <- unique(c("Pooled", statlist))
  all_numb <- unique(spcodefile2$NUMB)
  full_grid <- expand.grid(Year = firstyear:lastyear, NUMB = all_numb, STATION = all_stations, stringsAsFactors = FALSE)
  
  PER600$NUMB <- as.factor(as.integer(as.character(PER600$NUMB)))
  full_grid$NUMB <- as.factor(as.integer(as.character(full_grid$NUMB)))
  
  PER600 <- full_grid %>%
    left_join(PER600, by = c("Year", "NUMB", "STATION"))
  
  PER600$AdultsB[is.na(PER600$AdultsB)] <- 0
  PER600$YoungB[is.na(PER600$YoungB)] <- 0
  
  PER600 <- merge(PER600, nethrs_loc_SPA, by = c("STATION", "Year"), all.x = TRUE)
  PER600$NETHOURS <- as.numeric(as.character(PER600$NETHOURS))
  PER600$AdultsB <- as.numeric(as.character(PER600$AdultsB))
  PER600$YoungB <- as.numeric(as.character(PER600$YoungB))
  PER600[is.na(PER600)] <- 0
  PER600$ad600 <- (PER600$AdultsB/PER600$NETHOURS)*600 
  
  if (curr_season == "Breeding") {
    PER600$yg600 <- (PER600$YoungB/PER600$NETHOURS)*600 
    PER600$RI <- PER600$YoungB/PER600$AdultsB
    PER600$RI[!is.finite(PER600$RI)] <- 0  
  } else {
    PER600$yg600 <- 0
    PER600$RI <- 0
  }
  
  PER600 <- PER600 %>%
    mutate(NUMB = as.numeric(as.character(NUMB))) %>%
    mutate(NUMB = str_pad(NUMB, width = 5, side = "left", pad = "0"))
  
  spcode <- spcodefile  
  PER600 <- merge(PER600, spcode)
  
  model_data <- PER600 %>%
    mutate(AdultsB = as.numeric(as.character(AdultsB)),
           YoungB = as.numeric(as.character(YoungB)),
           NETHOURS = as.numeric(as.character(NETHOURS)),
           Year = as.numeric(Year)) %>%
    filter(!is.na(AdultsB), !is.na(NETHOURS), NETHOURS > 0)
  
  statlistx <- if(graph_sta == "N") "Pooled" else c("Pooled", statlist)
  
  for (j in statlistx){
    plot_chunk_AD <- list()
    plot_chunk_RI <- list()
    plotgroup <- 1
    
    spec_list <- model_data %>%
      filter(STATION == j) %>%
      group_by(SPEC) %>%
      filter(n() >= 3) %>%
      pull(SPEC) %>%
      unique() %>%
      as.character()
    
    spec_list <- sort(spec_list)
    
    if(length(spec_list) == 0) next
    
    for (i in seq_along(spec_list)){
      sp_name <- spec_list[i]
      spectr <- subset(model_data, model_data$SPEC == sp_name & model_data$STATION == j)   
      commonname <- head(spectr$COMMONNAME, 1)
      
      if (sum(spectr$AdultsB) > 0) {
        fits_AD <- tryCatch({
          m <- glm(AdultsB ~ Year, family = poisson, data = spectr, offset = log(NETHOURS))
          summ <- coef(summary(m))
          if ("Year" %in% rownames(summ)) {
            list(
              pred = data.frame(
                x = seq(min(spectr$Year), max(spectr$Year), length.out = 100),
                y = exp(coef(m)[1] + coef(m)[2] * seq(min(spectr$Year), max(spectr$Year), length.out = 100)) * 600
              ),
              stats = paste0("Trend=", formatC(summ["Year", 1], format="f", digits=3), 
                             ", P=", formatC(summ["Year", 4], format="f", digits=3)),
              color = ifelse(summ["Year", 1] > 0 & summ["Year", 4] < 0.05, "chartreuse4", 
                             ifelse(summ["Year", 1] < 0 & summ["Year", 4] < 0.05, "firebrick", "black"))
            )
          } else NULL
        }, error = function(e) NULL)
      } else {
        fits_AD <- NULL
      }
      
      p_AD <- ggplot(spectr, aes(x=Year, y=ad600)) + 
        geom_point(color="black", size=2) + 
        scale_x_continuous(
          limits = c(firstyear, lastyear), 
          breaks = seq(firstyear, lastyear, by = 2), 
          expand = expansion(mult = c(0.05, 0.05))
        ) + 
        scale_y_continuous(expand = expansion(mult = c(0.05, 0.35))) + 
        coord_cartesian(clip = "off") + 
        labs(title=commonname, y=ifelse(curr_season=="Breeding", "AD per 600 NH", "Birds per 600 NH"), x="") + theme_classic()
      
      if (!is.null(fits_AD)) {
        p_AD <- p_AD + geom_line(data=fits_AD$pred, aes(x=x, y=y), color=fits_AD$color) +
          annotate("text", x=-Inf, y=Inf, label=fits_AD$stats, size=3, hjust=-0.1, vjust=1.5) 
      }
      plot_chunk_AD[[length(plot_chunk_AD) + 1]] <- p_AD
      
      if (curr_season == "Breeding") {
        spectr_RI <- subset(spectr, AdultsB > 0 & !is.na(YoungB))
        
        if (nrow(spectr_RI) >= 3 && sum(spectr_RI$YoungB) > 0) {
          fits_RI <- tryCatch({
            m <- glm(YoungB ~ Year, family = poisson(link="log"), data = spectr_RI, offset = log(AdultsB))
            summ <- coef(summary(m))
            if ("Year" %in% rownames(summ)) {
              list(
                pred = data.frame(
                  x = seq(min(spectr_RI$Year), max(spectr_RI$Year), length.out = 100),
                  y = exp(coef(m)[1] + coef(m)[2] * seq(min(spectr_RI$Year), max(spectr_RI$Year), length.out = 100))
                ),
                stats = paste0("Trend=", formatC(summ["Year", 1], format="f", digits=3), 
                               ", P=", formatC(summ["Year", 4], format="f", digits=3)),
                color = ifelse(summ["Year", 1] > 0 & summ["Year", 4] < 0.05, "chartreuse4", 
                               ifelse(summ["Year", 1] < 0 & summ["Year", 4] < 0.05, "firebrick", "black"))
              )
            } else NULL
          }, error = function(e) NULL)
        } else { fits_RI <- NULL }
        
        p_RI <- ggplot(spectr, aes(x=Year, y=RI)) + 
          geom_point(color="black", size=2) + 
          scale_x_continuous(
            limits = c(firstyear, lastyear), 
            breaks = seq(firstyear, lastyear, by = 2), 
            expand = expansion(mult = c(0.05, 0.05))
          ) + 
          scale_y_continuous(expand = expansion(mult = c(0.05, 0.35))) + 
          coord_cartesian(clip = "off") + 
          labs(title=commonname, y="Productivity (YG/AD)", x="") + theme_classic()
        
        if (!is.null(fits_RI)) {
          p_RI <- p_RI + geom_line(data=fits_RI$pred, aes(x=x, y=y), color=fits_RI$color) +
            annotate("text", x=-Inf, y=Inf, label=fits_RI$stats, size=3, hjust=-0.1, vjust=1.5)
        }
        plot_chunk_RI[[length(plot_chunk_RI) + 1]] <- p_RI
      }
      
      if (length(plot_chunk_AD) == 12 || i == length(spec_list)) {
        if (length(plot_chunk_AD) > 0) {
          combined_AD <- do.call(arrangeGrob, c(plot_chunk_AD, ncol=4, nrow=3))
          ggsave(paste0(curr_season, "_", j, "_AD_trends_", plotgroup, ".png"), combined_AD, width=9, height=5, device="png")
        }
        if (curr_season == "Breeding" && length(plot_chunk_RI) > 0) {
          combined_RI <- do.call(arrangeGrob, c(plot_chunk_RI, ncol=4, nrow=3))
          ggsave(paste0(curr_season, "_", j, "_RI_trends_", plotgroup, ".png"), combined_RI, width=9, height=5, device="png")
        }
        
        plot_chunk_AD <- list()
        plot_chunk_RI <- list()
        plotgroup <- plotgroup + 1
      }
    }     
  }
}
message("\nAll Seasons Complete.")